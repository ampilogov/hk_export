import Combine
import UIKit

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
    @Published private(set) var refreshing = false
    @Published private var unstaged: [UUID: TreadmillHealthWorkout] = [:]
    @Published private var loadedRatings = false

    var startBlocked: Bool {
        state.walk == nil && (!loadedRatings || !unstaged.isEmpty || !pending.isEmpty || saving)
    }
    private lazy var recorder = TreadmillRecorder { [weak self] in self?.problem = $0 }
    private var subscriptions = Set<AnyCancellable>()
    private var lastCheckpoint = 0.0
    private let directory = TreadmillHealthWriter.checkpoints
    private var started = false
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
            self.recorder.record(kind, workoutID: self.state.walk?.id, service: service,
                                 characteristic: characteristic, data: data, detail: detail)
        }
        bluetooth.onPacket = { [weak self] service, characteristic, bytes in
            guard (service == "1826" || (service == "FFF0" && characteristic == "FFF1")),
                  let packet = TreadmillPacket.decode(characteristic, bytes) else { return }
            self?.receive(packet)
        }
        bluetooth.onDisconnect = { [weak self] in
            guard let self else { return }
            self.state.interrupted()
            self.checkpoint()
            self.recorder.finalize()
        }
        bluetooth.onCommandFailed = { [weak self] in self?.state.commandFailed($0) }
        bluetooth.setWorkoutActive(state.walk != nil)
        bluetooth.begin()
        Timer.publish(every: 1, on: .main, in: .common).autoconnect().sink { [weak self] _ in
            guard let self, let reading = self.state.reading,
                  Double(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9 - reading.time > 3 else { return }
            self.state.interrupted()
            self.checkpoint()
        }.store(in: &subscriptions)
        NotificationCenter.default.publisher(for: UIApplication.didEnterBackgroundNotification)
            .sink { [weak self] _ in
                self?.checkpoint()
                self?.recorder.flush()
            }.store(in: &subscriptions)
        NotificationCenter.default.publisher(for: UIApplication.didBecomeActiveNotification)
            .sink { [weak self] _ in self?.refreshEffort() }.store(in: &subscriptions)
        refreshEffort()
    }

    func command(_ command: TreadmillCommand) {
        recorder.recordAction(command, workoutID: state.walk?.id)
        switch command {
        case .start: guard !startBlocked, state.phase == .idle || state.phase == .paused else { return }
        case .speed, .incline: guard state.phase == .walking && !state.halting else { return }
        case .stop, .pause: break
        }
        guard bluetooth.send(command, freshStart: state.phase == .idle) else { return }
        state.requested(command, at: Double(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9)
    }

    func closeInterruptedWalk() {
        guard !bluetooth.connected, state.reading == nil, let walk = state.walk else { return }
        state.closeInterruptedWalk()
        if let finished = state.completed, finished.id == walk.id {
            finish(finished, offline: true)
        }
    }

    private func receive(_ packet: TreadmillPacket) {
        let now = Double(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9
        bluetooth.observeMachine(packet)
        let prior = state.walk?.id
        let phase = state.phase
        let displaced = state.accept(packet, time: now, date: Date())
        if let displaced { finish(displaced) }
        if let walk = state.walk {
            if prior != walk.id {
                state.walk?.device = device
                healthMessage = nil
                recorder.record("workoutStarted", workoutID: walk.id)
                bluetooth.setWorkoutActive(true)
            }
            if prior != walk.id || phase != state.phase || now - lastCheckpoint >= 5 {
                checkpoint()
                lastCheckpoint = now
            }
        } else if let prior, let finished = state.completed, finished.id == prior {
            finish(finished)
        }
        if case let .measurement(speed, grade, _, _, _) = packet {
            let paused: Bool? = state.phase == .paused ? true : (speed > 0 || state.phase == .idle ? false : nil)
            bluetooth.report(speed: speed, incline: grade, paused: paused)
        }
    }

    private func finish(_ finished: TreadmillWalk, offline: Bool = false) {
        recorder.record(offline ? "workoutClosedOffline" : "workoutFinished", workoutID: finished.id)
        recorder.finalize()
        bluetooth.setWorkoutActive(false)
        if finished.intervals.isEmpty {
            try? FileManager.default.removeItem(at: file(finished.id))
            healthMessage = "Too few readings for a Health workout. Raw data retained."
        } else {
            save(finished, finished: true)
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
            if var walk = latest {
                walk.partial = true
                walk.gaps += 1
                state.walk = walk
                device = walk.device
                recorder.record("workoutRecovered", workoutID: walk.id)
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
        guard !saving, (1...10).contains(effort), state.walk == nil,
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
