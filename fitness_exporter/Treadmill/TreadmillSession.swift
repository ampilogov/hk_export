import Combine
import UIKit

struct TreadmillSummary: Codable {
    let start: Date
    let seconds: Double
    let distance: Double
    let ascent: Double

    init(_ walk: TreadmillWalk) {
        start = walk.start
        seconds = walk.activeSeconds
        distance = walk.integrated
        ascent = walk.climb
    }
}

/// Owned by the application. Switching tabs must never interrupt a Bluetooth callback or an open file.
@MainActor
final class TreadmillSession: ObservableObject {
    static let shared = TreadmillSession()
    let bluetooth = TreadmillBluetooth()
    @Published private(set) var state = TreadmillState()
    @Published var problem: String?
    @Published private(set) var pending: [TreadmillHealthWorkout] = []
    @Published private(set) var healthMessage: String?
    @Published private(set) var saving = false
    @Published private(set) var healthError: String?
    private var refreshing = false
    @Published private var unstaged: [UUID: TreadmillHealthWorkout] = [:]
    @Published private var loadedRatings = false

    var startBlocked: Bool {
        state.recordingID == nil && (!loadedRatings || !unstaged.isEmpty || !pending.isEmpty || saving)
    }
    private lazy var recorder = TreadmillRecorder { [weak self] in self?.problem = $0 }
    private var subscriptions = Set<AnyCancellable>()
    private var lastCheckpoint = 0.0
    private let directory = TreadmillHealthWriter.checkpoints
    private var started = false
    private var deadline: DispatchWorkItem?
    private static let summaryKey = "Treadmill.lastWalk"
    @Published private(set) var lastWalk: TreadmillSummary?
    var recording: Bool { state.recordingID != nil }
    private var now: Double { Double(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9 }

    private var device: TreadmillDevice? {
        didSet {
            guard device != oldValue else { return }
            recorder.identify(device)
            state.walk?.device = device
        }
    }

    func begin() {
        guard !started else { return }
        started = true
        _ = recorder
        if let data = UserDefaults.standard.data(forKey: Self.summaryKey) {
            lastWalk = try? JSONDecoder().decode(TreadmillSummary.self, from: data)
        }
        bluetooth.loadPairing()
        recover()
        bluetooth.onIdentity = { [weak self] identity in
            guard let self else { return }
            if self.device?.id == identity.id {
                self.device?.name = identity.name
            } else {
                self.device = identity
            }
        }
        bluetooth.onLog = { [weak self] kind, service, characteristic, data, detail in
            guard let self else { return }
            if service == "180A", kind == "received", let characteristic, let data {
                self.device?.observe(characteristic, bytes: data)
            }
            guard let id = self.state.recordingID else { return }
            self.recorder.record(kind, workoutID: id, service: service,
                                 characteristic: characteristic, data: data, detail: detail)
        }
        bluetooth.onPacket = { [weak self] service, characteristic, bytes in
            guard let self, self.bluetooth.engaged,
                  let packet = self.state.livePacket(service, characteristic, bytes) else { return }
            self.bluetooth.observeMachine(packet, isFTMS: service == "1826")
            self.receive(packet)
        }
        bluetooth.onInterruption = { [weak self] in
            guard let self else { return }
            self.state.interrupted()
            self.checkpoint()
            if self.state.walk != nil { self.recorder.flush() }
        }
        bluetooth.onCommandFailed = { [weak self] command in
            guard let self else { return }
            self.state.commandFailed(command)
            if self.recording, self.state.walk == nil, !command.reducesMotion, !self.bluetooth.haltUnconfirmed {
                self.problem = self.bluetooth.issue ?? "Start failed. Check the belt."
                self.release()
            }
        }
        if recording, !state.requiresManualEnd {
            bluetooth.open()
            bluetooth.setWorkoutActive(true)
        }
        NotificationCenter.default.publisher(for: UIApplication.didEnterBackgroundNotification)
            .sink { [weak self] _ in
                guard let self else { return }
                if !self.recording { self.disconnect(); return }
                self.checkpoint()
                self.recorder.flush()
            }.store(in: &subscriptions)
        NotificationCenter.default.publisher(for: UIApplication.didBecomeActiveNotification)
            .sink { [weak self] _ in self?.refreshEffort() }.store(in: &subscriptions)
        refreshEffort()
    }

    func connect() {
        guard !bluetooth.engaged, !recording, !startBlocked else { return }
        state = TreadmillState()
        problem = nil
        healthMessage = nil
        bluetooth.open()
        scheduleDeadline(seconds: 45)
    }

    private func scheduleDeadline(seconds: Double) {
        deadline?.cancel()
        let task = DispatchWorkItem { [weak self] in
            guard let self, self.state.walk == nil, self.bluetooth.engaged else { return }
            let message = self.recording
                ? "Movement unconfirmed. Check the belt and use the remote."
                : "Connection expired. Wake the treadmill and reconnect."
            self.release()
            self.problem = message
        }
        deadline = task
        DispatchQueue.main.asyncAfter(deadline: .now() + seconds, execute: task)
    }

    func disconnect() {
        guard !recording, bluetooth.engaged else { return }
        release()
    }

    private func release() {
        deadline?.cancel()
        deadline = nil
        state = TreadmillState()
        bluetooth.close()
        recorder.finalize()
        device = nil
    }

    func startWorkout(from phase: TreadmillState.Phase) {
        guard phase == state.phase, !recording, !startBlocked, bluetooth.isReady, bluetooth.pendingCommand == nil,
              UIApplication.shared.applicationState == .active,
              state.phase == .idle || state.phase == .paused || state.phase == .walking else { return }
        let id = UUID()
        recorder.prepareStart()
        state.beginRecording(id: id)
        recorder.record("recordingRequested", workoutID: id, detail: bluetooth.activeFeeds)
        if phase != .walking {
            recorder.recordAction(.start, workoutID: id)
            guard bluetooth.send(.start, freshStart: phase == .idle) else {
                release()
                problem = "Couldn’t start. Check the treadmill."
                return
            }
            state.requested(.start, at: now)
        }
        // Joining an already moving belt never sends a motion command.
        bluetooth.setWorkoutActive(true)
        scheduleDeadline(seconds: 15)
    }

    func command(_ command: TreadmillCommand) {
        guard let id = state.recordingID else { return }
        switch command {
        case .start: guard state.walk != nil, state.phase == .paused else { return }
        case .speed, .incline: guard state.phase == .walking && !state.halting else { return }
        case .pause: guard state.walk != nil else { return }
        case .stop: break
        }
        recorder.recordAction(command, workoutID: id)
        guard bluetooth.send(command) else { return }
        state.requested(command, at: now)
    }

    // Explicitly end the local recording without implying a physical stop.
    func endRecording() {
        guard recording else { return }
        state.endRecording()
        if let finished = state.completed { finish(finished, offline: true) }
        else { release() }
    }

    private func receive(_ packet: TreadmillPacket) {
        let now = self.now
        let hadWalk = state.walk != nil
        let wasRecording = recording
        let phase = state.phase
        state.accept(packet, time: now, date: Date())
        if state.requiresManualEnd {
            checkpoint()
            bluetooth.close()
            recorder.flush()
            return
        }
        if let walk = state.walk {
            if !hadWalk {
                deadline?.cancel()
                deadline = nil
                recorder.confirmStart()
                state.walk?.device = device
                healthMessage = nil
                recorder.record("workoutStarted", workoutID: walk.id)
            }
            if !hadWalk || phase != state.phase || now - lastCheckpoint >= 5 {
                checkpoint()
                lastCheckpoint = now
            }
        } else if wasRecording && !recording {
            if let finished = state.completed { finish(finished) }
            else { release() }
            return
        }
        if case let .measurement(speed, _, _, _, _) = packet {
            let paused: Bool? = state.phase == .paused ? true : (speed > 0 || state.phase == .idle ? false : nil)
            bluetooth.report(speed: speed, paused: paused)
        }
    }

    private func finish(_ finished: TreadmillWalk, offline: Bool = false) {
        save(finished, finished: true)
        recorder.record(offline ? "workoutClosedOffline" : "workoutFinished", workoutID: finished.id)
        release()
        lastWalk = TreadmillSummary(finished)
        if let data = try? JSONEncoder().encode(lastWalk) {
            UserDefaults.standard.set(data, forKey: Self.summaryKey)
        }
        if finished.intervals.isEmpty {
            try? FileManager.default.removeItem(at: file(finished.id))
            healthMessage = "Too few readings for a Health workout. Raw data retained."
        } else {
            stage(finished)
        }
    }

    private struct Checkpoint: Codable {
        let walk: TreadmillWalk
        let finished: Bool
    }

    private func file(_ id: UUID) -> URL { directory.appendingPathComponent(id.uuidString + ".plist") }

    private func checkpoint() {
        if let walk = state.walk { save(walk, finished: false) }
    }

    private func save(_ walk: TreadmillWalk, finished: Bool) {
        do {
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            try PropertyListEncoder().encode(Checkpoint(walk: walk, finished: finished))
                .write(to: file(walk.id), options: [.atomic, .completeFileProtectionUntilFirstUserAuthentication])
        } catch { problem = "Workout recovery file failed. \(error.localizedDescription)" }
    }

    private func recover() {
        guard FileManager.default.fileExists(atPath: directory.path) else { return }
        do {
            var latest: TreadmillWalk?
            for url in try FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil)
            where url.pathExtension == "plist" {
                let saved: Checkpoint
                do {
                    saved = try PropertyListDecoder().decode(Checkpoint.self, from: Data(contentsOf: url))
                    guard url.lastPathComponent == file(saved.walk.id).lastPathComponent else {
                        throw CocoaError(.fileReadCorruptFile)
                    }
                } catch {
                    problem = "Unreadable treadmill checkpoint. \(error.localizedDescription)"
                    continue
                }
                if saved.finished { stage(saved.walk) }
                else if saved.walk.end > (latest?.end ?? .distantPast) { latest = saved.walk }
            }
            if var walk = latest,
               walk.requiresManualEnd == true || (bluetooth.paired && walk.device?.id == bluetooth.pairedID) {
                device = walk.device
                if walk.requiresManualEnd != true {
                    walk.partial = true
                    walk.gaps += 1
                    recorder.record("workoutRecovered", workoutID: walk.id)
                }
                state.walk = walk
            }
        } catch { problem = "Couldn't recover treadmill workout. \(error.localizedDescription)" }
    }

    private func loadRatings() async throws {
        do {
            pending = try await TreadmillHealthWriter.shared.awaitingEffort()
            loadedRatings = true
        } catch {
            loadedRatings = false
            throw error
        }
    }

    private func stage(_ walk: TreadmillWalk) {
        unstaged[walk.id] = walk.health
        Task { await transfer(walk.id) }
    }

    private var transferring = Set<UUID>()

    private func transfer(_ id: UUID) async {
        guard let workout = unstaged[id], transferring.insert(id).inserted else { return }
        defer { transferring.remove(id) }
        let writer = TreadmillHealthWriter.shared
        do {
            try await writer.stage(workout)
        } catch {
            healthError = "Workout summary pending. \(error.localizedDescription)"
            return
        }
        do { try await loadRatings() }
        catch { healthError = error.localizedDescription }
        unstaged[id] = nil
        do {
            try await writer.sync(id)
            try await loadRatings()
        } catch { healthError = error.localizedDescription }
    }

    func refreshEffort() {
        guard !refreshing, !saving, UIApplication.shared.applicationState == .active else { return }
        refreshing = true
        Task {
            defer { refreshing = false }
            for id in Array(unstaged.keys) { await transfer(id) }
            do {
                try await loadRatings()
                let saved = try await TreadmillHealthWriter.shared.retryPending()
                if saved > 0 {
                    try await loadRatings()
                    healthMessage = "Saved pending walks to Health."
                }
                if unstaged.isEmpty { healthError = nil }
            } catch { healthError = error.localizedDescription }
        }
    }

    func rate(_ workout: TreadmillHealthWorkout, effort: Int) {
        guard !saving, (1...10).contains(effort), !recording,
              pending.first?.id == workout.id else { return }
        saving = true
        Task {
            do {
                let writer = TreadmillHealthWriter.shared
                try await writer.rate(workout.id, effort: effort)
                recorder.identify(workout.device)
                recorder.recordEffort(effort, workoutID: workout.id)
                recorder.finalize()
                recorder.identify(device)
                try await loadRatings()
            } catch {
                saving = false
                healthError = error.localizedDescription
                return
            }
            // Release the controls once the rating is durable, even if Health is locked.
            saving = false
            do {
                try await TreadmillHealthWriter.shared.sync(workout.id)
                healthMessage = "Saved indoor walk and effort to Health."
                if unstaged.isEmpty { healthError = nil }
            } catch { healthError = error.localizedDescription }
        }
    }
}
