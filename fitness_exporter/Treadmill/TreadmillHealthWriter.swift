import Foundation
import HealthKit

/// Active intervals with increments, in metres. A gap represents a pause.
/// These values belong to the HealthKit handoff only, never the raw BLE files.
struct TreadmillHealthInterval: Codable, Equatable {
    let start: Date
    let end: Date
    let distance: Double?
    let elevation: Double?
}

struct TreadmillHealthWorkout: Codable, Equatable, Identifiable {
    let id: UUID
    let start: Date
    let end: Date
    let intervals: [TreadmillHealthInterval]
    var effort: Int?
    var device: TreadmillDevice? = nil
    var savedWorkoutID: UUID?

    var preview: String {
        let duration = intervals.reduce(0) { $0 + $1.end.timeIntervalSince($1.start) }
        func metres(_ values: [Double]) -> String {
            values.isEmpty ? "—" : String(format: "%.1f m", values.reduce(0, +))
        }
        return [
            String(format: "%.0f s active", duration),
            "\(metres(intervals.compactMap(\.distance))) distance",
            "\(metres(intervals.compactMap(\.elevation))) ascent",
            effort.map { "Effort \($0)/10" } ?? "Effort required"
        ].joined(separator: " · ")
    }
}

enum TreadmillHealthError: LocalizedError {
    case effort, intervals, authorization, unavailable, locked, conflict, missing

    var errorDescription: String? {
        switch self {
        case .effort: return "Choose an effort rating from 1 to 10."
        case .intervals: return "Check the treadmill workout times and measurements before saving to Health."
        case .authorization: return "Allow Health access for this workout and its measurements, then retry."
        case .unavailable: return "Health is unavailable on this device."
        case .locked: return "Unlock your phone to finish linking the workout and effort."
        case .conflict: return "A different version of this workout already exists."
        case .missing: return "Couldn’t find the walk to attach effort. Check Health access and retry."
        }
    }
}

/// Independent of the recording and upload queues. A crash before the effort prompt or during
/// a HealthKit call leaves the workout in Application Support for the next foreground launch.
actor TreadmillHealthWriter {
    static let checkpoints = URL.applicationSupportDirectory.appending(path: "TreadmillState")
    static let shared = TreadmillHealthWriter(
        directory: URL.applicationSupportDirectory.appending(path: "TreadmillHealth", directoryHint: .isDirectory),
        checkpoints: checkpoints,
        save: { try await TreadmillHealthStore().saveWorkout($0) },
        link: { try await TreadmillHealthStore().linkEffort($0, to: $1) }
    )

    private let directory: URL
    private let checkpoints: URL?
    private let save: (TreadmillHealthPlan) async throws -> UUID
    private let link: (TreadmillHealthPlan, UUID) async throws -> Void
    private var inFlight: [UUID: Task<Void, Error>] = [:]

    init(directory: URL, checkpoints: URL? = nil, save: @escaping (TreadmillHealthPlan) async throws -> UUID,
         link: @escaping (TreadmillHealthPlan, UUID) async throws -> Void) {
        self.directory = directory
        self.checkpoints = checkpoints
        self.save = save
        self.link = link
    }

    func stage(_ workout: TreadmillHealthWorkout) throws {
        let url = location(workout.id)
        if FileManager.default.fileExists(atPath: url.path) {
            var prior = try load(url)
            prior.effort = workout.effort
            prior.savedWorkoutID = workout.savedWorkoutID
            guard prior == workout else { throw TreadmillHealthError.conflict }
            return
        }
        try persist(workout)
    }

    func awaitingEffort() throws -> [TreadmillHealthWorkout] {
        try pending().filter { $0.effort == nil }
    }

    func rate(_ id: UUID, effort: Int) throws {
        guard (1...10).contains(effort) else { throw TreadmillHealthError.effort }
        let url = location(id)
        guard FileManager.default.fileExists(atPath: url.path) else { throw TreadmillHealthError.missing }
        var workout = try load(url)
        guard workout.effort == nil || workout.effort == effort else { throw TreadmillHealthError.conflict }
        workout.effort = effort
        try persist(workout)
    }

    // The effort can arrive while Health is authorizing or building the walk.
    // Reload after every suspension so a late write cannot overwrite the rating.
    func sync(_ id: UUID) async throws {
        if let task = inFlight[id] {
            try await task.value
            return
        }
        let task = Task {
            defer { inFlight[id] = nil }
            let url = location(id)
            // A concurrent sync may have linked the rating before this call began.
            guard FileManager.default.fileExists(atPath: url.path) else { return }
            var walk = try load(url)
            // Never retire a rated handoff while an older checkpoint could recreate it.
            if let checkpoints {
                let file = checkpoints.appendingPathComponent(url.lastPathComponent)
                do { try FileManager.default.removeItem(at: file) }
                catch CocoaError.fileNoSuchFile { }
            }
            if walk.savedWorkoutID == nil {
                var base = walk
                base.effort = nil
                let saved = try await save(TreadmillHealthPlan(base))
                walk = try load(url)
                walk.savedWorkoutID = saved
                try persist(walk)
            }
            guard let saved = walk.savedWorkoutID, walk.effort != nil else { return }
            try await link(TreadmillHealthPlan(walk), saved)
            try FileManager.default.removeItem(at: url)
        }
        inFlight[id] = task
        try await task.value
    }

    @discardableResult
    func retryPending() async throws -> Int {
        var failure: Error?
        var saved = 0
        for workout in try pending() where workout.savedWorkoutID == nil || workout.effort != nil {
            guard FileManager.default.fileExists(atPath: location(workout.id).path)
            else { continue }
            do {
                try await sync(workout.id)
                saved += 1
            } catch { failure = error }
        }
        if let failure { throw failure }
        return saved
    }

    private func location(_ id: UUID) -> URL { directory.appendingPathComponent(id.uuidString + ".plist") }

    private func persist(_ workout: TreadmillHealthWorkout) throws {
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        try PropertyListEncoder().encode(workout).write(
            to: location(workout.id), options: [.atomic, .completeFileProtectionUntilFirstUserAuthentication])
    }

    private func load(_ url: URL) throws -> TreadmillHealthWorkout {
        let workout = try PropertyListDecoder().decode(TreadmillHealthWorkout.self, from: Data(contentsOf: url))
        guard url.lastPathComponent == location(workout.id).lastPathComponent else {
            throw TreadmillHealthError.conflict
        }
        return workout
    }

    private func pending() throws -> [TreadmillHealthWorkout] {
        guard FileManager.default.fileExists(atPath: directory.path) else { return [] }
        let files = try FileManager.default.contentsOfDirectory(at: directory, includingPropertiesForKeys: nil)
        var pending = [TreadmillHealthWorkout]()
        for url in files where url.pathExtension == "plist" {
            do { pending.append(try load(url)) }
            catch {
                // Leave the original in place. One bad handoff must not block every future walk.
                CustomLogger.log("[Treadmill] Could not load \(url.lastPathComponent): \(error.localizedDescription)")
            }
        }
        return pending.sorted { $0.start < $1.start }
    }
}

/// Pure conversion, also exercised in tests without constructing a HealthKit store.
struct TreadmillHealthPlan {
    let workout: TreadmillHealthWorkout
    let pauses: [DateInterval]

    init(_ workout: TreadmillHealthWorkout) throws {
        if let rating = workout.effort, !(1...10).contains(rating) { throw TreadmillHealthError.effort }
        guard !workout.intervals.isEmpty else { throw TreadmillHealthError.intervals }
        var previous = workout.start
        var pauses = [DateInterval]()
        for point in workout.intervals {
            guard point.start >= previous, point.end > point.start, point.end <= workout.end,
                  [point.distance, point.elevation].compactMap({ $0 }).allSatisfy({ $0.isFinite && $0 >= 0 }) else { throw TreadmillHealthError.intervals }
            if previous < point.start { pauses.append(DateInterval(start: previous, end: point.start)) }
            previous = point.end
        }
        if previous < workout.end { pauses.append(DateInterval(start: previous, end: workout.end)) }
        self.workout = workout
        self.pauses = pauses
    }

    var identifier: String { "treadmill.\(workout.id.uuidString)" }

    static let sessionKey = "TreadmillWorkoutID"

    private func metadata(_ suffix: String) -> [String: Any] {
        [HKMetadataKeySyncIdentifier: identifier + suffix, HKMetadataKeySyncVersion: 1, Self.sessionKey: identifier]
    }

    var workoutMetadata: [String: Any] {
        var values = metadata("")
        values[HKMetadataKeyExternalUUID] = workout.id.uuidString
        values[HKMetadataKeyIndoorWorkout] = true
        let elevation = workout.intervals.compactMap(\.elevation)
        if !elevation.isEmpty {
            values[HKMetadataKeyElevationAscended] = HKQuantity(unit: .meter(), doubleValue: elevation.reduce(0, +))
        }
        return values
    }

    var events: [HKWorkoutEvent] {
        pauses.flatMap {
            [
                HKWorkoutEvent(type: .pause, dateInterval: DateInterval(start: $0.start, duration: 0), metadata: nil),
                HKWorkoutEvent(type: .resume, dateInterval: DateInterval(start: $0.end, duration: 0), metadata: nil)
            ]
        }
    }

    var device: HKDevice {
        let source = workout.device
        return HKDevice(name: source?.name ?? "TM12GY", manufacturer: source?.manufacturer,
                        model: source?.model ?? "TM12GY", hardwareVersion: source?.hardware,
                        firmwareVersion: source?.firmware, softwareVersion: source?.software,
                        localIdentifier: nil, udiDeviceIdentifier: nil)
    }

    var samples: [HKQuantitySample] {
        var samples = [HKQuantitySample]()
        let device = self.device
        for (index, slice) in workout.intervals.enumerated() {
            if let distance = slice.distance, distance > 0 {
                var values = metadata(".distance.\(index)")
                if let elevation = slice.elevation {
                    values[HKMetadataKeyElevationAscended] = HKQuantity(unit: .meter(), doubleValue: elevation)
                }
                samples.append(HKQuantitySample(type: HKQuantityType(.distanceWalkingRunning),
                    quantity: HKQuantity(unit: .meter(), doubleValue: distance),
                    start: slice.start, end: slice.end, device: device, metadata: values))
            }
        }
        return samples
    }

    var effortSample: HKQuantitySample? {
        guard let rating = workout.effort else { return nil }
        var values = metadata(".effort")
        values[HKMetadataKeyWasUserEntered] = true
        return HKQuantitySample(type: HKQuantityType(.workoutEffortScore),
            quantity: HKQuantity(unit: .appleEffortScore(), doubleValue: Double(rating)),
            start: workout.start, end: workout.end, metadata: values)
    }
}

private struct TreadmillHealthStore {
    private let store = HKHealthStore()

    func saveWorkout(_ plan: TreadmillHealthPlan) async throws -> UUID {
        guard HKHealthStore.isHealthDataAvailable() else { throw TreadmillHealthError.unavailable }
        let samples = plan.samples
        let types: Set<HKSampleType> = Set(samples.map(\.sampleType)).union([.workoutType()])
        try await store.requestAuthorization(toShare: types, read: types)
        guard types.allSatisfy({ store.authorizationStatus(for: $0) == .sharingAuthorized }) else {
            throw TreadmillHealthError.authorization
        }
        if let existing = try await lookup(.workoutType(), plan.identifier).first as? HKWorkout {
            return existing.uuid
        }
        return try await build(plan, samples: samples).uuid
    }

    func linkEffort(_ plan: TreadmillHealthPlan, to id: UUID) async throws {
        guard let effort = plan.effortSample, let score = plan.workout.effort else {
            throw TreadmillHealthError.effort
        }
        try await store.requestAuthorization(toShare: [effort.sampleType], read: [effort.sampleType, .workoutType()])
        guard store.authorizationStatus(for: effort.sampleType) == .sharingAuthorized else {
            throw TreadmillHealthError.authorization
        }
        guard let workout = try await lookup(.workoutType(), plan.identifier)
            .first(where: { $0.uuid == id }) as? HKWorkout else {
            throw TreadmillHealthError.missing
        }
        let rating: HKSample
        if let existing = try await lookup(effort.sampleType, plan.identifier + ".effort").first {
            guard let prior = existing as? HKQuantitySample,
                  prior.quantity.doubleValue(for: .appleEffortScore()) == Double(score) else {
                throw TreadmillHealthError.conflict
            }
            let query = HKWorkoutEffortRelationshipQueryDescriptor(
                predicate: HKQuery.predicateForObject(with: workout.uuid), anchor: nil, option: .default)
            let result = try await query.result(for: store)
            if result.relationships.contains(where: {
                $0.samples?.contains(where: { $0.uuid == existing.uuid }) == true
            }) { return }
            rating = existing
        } else {
            try await store.save(effort)
            rating = effort
        }
        guard try await store.relateWorkoutEffortSample(rating, with: workout, activity: nil) else {
            throw TreadmillHealthError.locked
        }
    }

    private func build(_ plan: TreadmillHealthPlan, samples: [HKQuantitySample]) async throws -> HKWorkout {
        let configuration = HKWorkoutConfiguration()
        configuration.activityType = .walking
        configuration.locationType = .indoor
        let builder = HKWorkoutBuilder(healthStore: store, configuration: configuration, device: plan.device)
        try await builder.beginCollection(at: plan.workout.start)
        do {
            try await builder.addMetadata(plan.workoutMetadata)
            if !plan.pauses.isEmpty { try await builder.addWorkoutEvents(plan.events) }
            // addSamples can persist individual quantities before finishWorkout commits.
            // Reuse any such samples on retry instead of saving duplicates.
            for type in Set(samples.map(\.sampleType)) {
                let saved = try await lookup(type, plan.identifier, metadataKey: TreadmillHealthPlan.sessionKey)
                var byID = [String: HKSample]()
                for sample in saved {
                    if let key = sample.metadata?[HKMetadataKeySyncIdentifier] as? String { byID[key] = sample }
                }
                let batch: [HKSample] = samples.filter { $0.sampleType == type }.map {
                    let key = $0.metadata?[HKMetadataKeySyncIdentifier] as? String
                    return key.flatMap { byID[$0] } ?? $0
                }
                try await builder.addSamples(batch)
            }
            try await builder.endCollection(at: plan.workout.end)
        } catch {
            builder.discardWorkout()
            throw error
        }
        guard let workout = try await builder.finishWorkout() else { throw TreadmillHealthError.locked }
        return workout
    }

    private func lookup(
        _ type: HKSampleType, _ key: String, metadataKey: String = HKMetadataKeySyncIdentifier
    ) async throws -> [HKSample] {
        // An external source can also use these metadata keys. Only reuse our own samples.
        let predicate = NSCompoundPredicate(andPredicateWithSubpredicates: [
            HKQuery.predicateForObjects(from: HKSource.default()),
            HKQuery.predicateForObjects(withMetadataKey: metadataKey, operatorType: .equalTo, value: key)
        ])
        return try await withCheckedThrowingContinuation { continuation in
            store.execute(HKSampleQuery(sampleType: type, predicate: predicate,
                                        limit: HKObjectQueryNoLimit, sortDescriptors: nil) { _, result, error in
                if let error { continuation.resume(throwing: error) }
                else { continuation.resume(returning: result ?? []) }
            })
        }
    }
}
