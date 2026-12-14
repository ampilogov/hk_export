import HealthKit
import XCTest
@testable import fitness_exporter

final class TreadmillHealthWriterTests: XCTestCase {
    private let start = Date(timeIntervalSinceReferenceDate: 765_432_123.456789)

    private func workout(effort: Int? = 7) -> TreadmillHealthWorkout {
        TreadmillHealthWorkout(
            id: UUID(), start: start, end: start + 30,
            intervals: [
                .init(start: start, end: start + 5, distance: 4, elevation: 0.1),
                .init(start: start + 5, end: start + 10, distance: 5, elevation: 0.4),
                .init(start: start + 25, end: start + 30, distance: 6, elevation: 0.25)
            ], effort: effort)
    }

    private func folder() -> URL {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        addTeardownBlock {
            if FileManager.default.fileExists(atPath: directory.path) {
                try FileManager.default.removeItem(at: directory)
            }
        }
        return directory
    }

    func test_plan_preservesIntervalsAndAssociations() throws {
        let input = workout()
        let plan = try TreadmillHealthPlan(input)
        XCTAssertTrue(input.preview.contains("15 s active"))
        XCTAssertEqual(plan.events.map(\.type), [.pause, .resume])
        XCTAssertEqual(plan.events.map(\.dateInterval.start), [start + 10, start + 25])
        let metadata = plan.workoutMetadata
        XCTAssertEqual(metadata[HKMetadataKeyIndoorWorkout] as? Bool, true)
        XCTAssertEqual(metadata[HKMetadataKeyExternalUUID] as? String, input.id.uuidString)
        XCTAssertEqual((metadata[HKMetadataKeyElevationAscended] as? HKQuantity)?.doubleValue(for: .meter()), 0.75)
        let samples = plan.samples
        let distances = samples.filter { $0.quantityType == HKQuantityType(.distanceWalkingRunning) }
        let steps = samples.filter { $0.quantityType == HKQuantityType(.stepCount) }
        XCTAssertEqual(distances.map { $0.quantity.doubleValue(for: .meter()) }, [4, 5, 6])
        XCTAssertTrue(steps.isEmpty)
        XCTAssertEqual(distances.map {
            ($0.metadata?[HKMetadataKeyElevationAscended] as? HKQuantity)?.doubleValue(for: .meter())
        }, [0.1, 0.4, 0.25])
        let effort = try XCTUnwrap(plan.effortSample)
        XCTAssertEqual(effort.quantityType, HKQuantityType(.workoutEffortScore))
        XCTAssertEqual(effort.quantity.doubleValue(for: .appleEffortScore()), 7)
        XCTAssertEqual(effort.metadata?[HKMetadataKeyWasUserEntered] as? Bool, true)
        let keys = (samples + [effort]).compactMap { $0.metadata?[HKMetadataKeySyncIdentifier] as? String }
        XCTAssertEqual(Set(keys).count, 4)
        let retry = try TreadmillHealthPlan(input)
        XCTAssertEqual(keys, (retry.samples + [try XCTUnwrap(retry.effortSample)]).compactMap {
            $0.metadata?[HKMetadataKeySyncIdentifier] as? String
        })
    }

    func test_plan_rejectsInvalidEffortAndMeasurements() {
        for value in [0, 11] { XCTAssertThrowsError(try TreadmillHealthPlan(workout(effort: value))) }
        let bad: [TreadmillHealthInterval] = [
            .init(start: start, end: start, distance: 1, elevation: 1),
            .init(start: start, end: start + 3, distance: .nan, elevation: nil),
            .init(start: start, end: start + 3, distance: 1, elevation: -1),
            .init(start: start, end: start + 31, distance: 1, elevation: 1)
        ]
        for intervals in bad.map({ [$0] }) + [[], Array(workout().intervals.reversed())] {
            let value = TreadmillHealthWorkout(id: UUID(), start: start, end: start + 30, intervals: intervals,
                                               effort: 7)
            XCTAssertThrowsError(try TreadmillHealthPlan(value))
        }
    }

    func test_finish_savesBeforeEffort_thenLinksSameWorkoutAfterRelaunch() async throws {
        let directory = folder()
        let input = workout(effort: nil)
        let healthID = UUID()
        var creates = 0
        let checkpoints = folder()
        try FileManager.default.createDirectory(at: checkpoints, withIntermediateDirectories: true)
        let file = checkpoints.appendingPathComponent(input.id.uuidString + ".plist")
        try Data().write(to: file)
        let first = TreadmillHealthWriter(directory: directory, checkpoints: checkpoints, save: { plan in
            XCTAssertNil(plan.effortSample)
            creates += 1
            return healthID
        }, link: { _, _ in XCTFail("No effort entered yet") })
        try await first.stage(input)
        try await first.sync(input.id)
        XCTAssertEqual(creates, 1)
        XCTAssertFalse(FileManager.default.fileExists(atPath: file.path))
        let pending = try await first.awaitingEffort()
        XCTAssertEqual(pending.first?.savedWorkoutID, healthID)
        var links = 0
        let next = TreadmillHealthWriter(directory: directory, checkpoints: checkpoints, save: { _ in
            XCTFail("Duplicated workout")
            return UUID()
        }, link: { plan, id in
            XCTAssertEqual(id, healthID)
            XCTAssertEqual(plan.workout.effort, 6)
            links += 1
        })
        try await next.retryPending()
        XCTAssertEqual(links, 0)
        try await next.rate(input.id, effort: 6)
        try await next.sync(input.id)
        try await next.sync(input.id)
        XCTAssertEqual(links, 1)
        let remaining = try await next.awaitingEffort()
        XCTAssertTrue(remaining.isEmpty)
        do {
            try await next.rate(input.id, effort: 6)
            XCTFail("An old sheet must not recreate a workout")
        } catch TreadmillHealthError.missing {}
    }

    func test_effortWhileWorkoutIsSaving_joinsOneSave() async throws {
        let input = workout(effort: nil)
        var creates = 0
        var links = 0
        let started = expectation(description: "Workout save started")
        let (release, gate) = AsyncStream<Void>.makeStream()
        let writer = TreadmillHealthWriter(directory: folder(), save: { plan in
            creates += 1
            started.fulfill()
            for await _ in release { break }
            return plan.workout.id
        }, link: { plan, id in
            XCTAssertEqual(id, input.id)
            XCTAssertEqual(plan.workout.effort, 7)
            links += 1
        })
        try await writer.stage(input)
        async let save: Void = writer.sync(input.id)
        await fulfillment(of: [started], timeout: 3)
        defer { gate.finish() }
        try await writer.rate(input.id, effort: 7)
        gate.yield(())
        try await writer.sync(input.id)
        try await save
        XCTAssertEqual(creates, 1)
        XCTAssertEqual(links, 1)
    }

    func test_checkpointCleanupFailure_keepsRatedHandoffForRetry() async throws {
        let directory = folder()
        let checkpoints = folder()
        let input = workout()
        try Data().write(to: checkpoints) // A file in place of the directory causes ENOTDIR.
        let writer = TreadmillHealthWriter(directory: directory, checkpoints: checkpoints,
            save: { _ in XCTFail("Unsafe cleanup"); return UUID() }, link: { _, _ in XCTFail() })
        try await writer.stage(input)
        do {
            try await writer.sync(input.id)
            XCTFail("Expected cleanup failure")
        } catch {}
        try FileManager.default.removeItem(at: checkpoints)
        try FileManager.default.createDirectory(at: checkpoints, withIntermediateDirectories: true)
        let checkpoint = checkpoints.appendingPathComponent(input.id.uuidString + ".plist")
        try Data().write(to: checkpoint)
        let retry = TreadmillHealthWriter(directory: directory, checkpoints: checkpoints,
            save: { _ in UUID() }, link: { plan, _ in XCTAssertEqual(plan.workout.effort, 7) })
        let count = try await retry.retryPending()
        XCTAssertEqual(count, 1)
        XCTAssertFalse(FileManager.default.fileExists(atPath: checkpoint.path))
    }

    func test_retry_failedLinkNeverRecreatesWorkout() async throws {
        let input = workout(effort: nil)
        let directory = folder()
        let id = UUID()
        let writer = TreadmillHealthWriter(directory: directory, save: { _ in id },
                                            link: { _, _ in throw TreadmillHealthError.locked })
        try await writer.stage(input)
        try await writer.sync(input.id)
        try await writer.rate(input.id, effort: 9)
        do {
            try await writer.sync(input.id)
            XCTFail("Expected locked Health store")
        } catch TreadmillHealthError.locked {}
        try await writer.stage(input)
        let next = TreadmillHealthWriter(directory: directory, save: { _ in
            XCTFail("Unexpected second workout")
            return UUID()
        }, link: { plan, saved in
            XCTAssertEqual(saved, id)
            XCTAssertEqual(plan.workout.effort, 9)
        })
        let count = try await next.retryPending()
        XCTAssertEqual(count, 1)
    }

    func test_pendingFileWithOldStepFields_cannotWriteSteps() throws {
        let old = try PropertyListEncoder().encode(workout())
        var data = try XCTUnwrap(PropertyListSerialization.propertyList(from: old, format: nil) as? [String: Any])
        var intervals = try XCTUnwrap(data["intervals"] as? [[String: Any]])
        intervals[0]["steps"] = 1_000_000
        data["intervals"] = intervals
        let bytes = try PropertyListSerialization.data(fromPropertyList: data, format: .binary, options: 0)
        let loaded = try PropertyListDecoder().decode(TreadmillHealthWorkout.self, from: bytes)
        let plan = try TreadmillHealthPlan(loaded)
        XCTAssertEqual(Set(plan.samples.map { $0.quantityType.identifier }), [
            HKQuantityTypeIdentifier.distanceWalkingRunning.rawValue
        ])
        XCTAssertFalse(plan.workoutMetadata.keys.contains { $0.lowercased().contains("energy") })
    }

    func test_retry_preservesRatingWhenInitialSaveFails() async throws {
        let directory = folder()
        let input = workout(effort: nil)
        let writer = TreadmillHealthWriter(directory: directory, save: { _ in throw TreadmillHealthError.locked },
                                           link: { _, _ in XCTFail() })
        try await writer.stage(input)
        try await writer.rate(input.id, effort: 5)
        do {
            try await writer.sync(input.id)
            XCTFail()
        } catch TreadmillHealthError.locked {}
        let next = TreadmillHealthWriter(directory: directory, save: { _ in UUID() },
                                         link: { plan, _ in XCTAssertEqual(plan.workout.effort, 5) })
        let count = try await next.retryPending()
        XCTAssertEqual(count, 1)
    }

    func test_recovery_keepsDamagedFileAndLoadsOtherWorkouts() async throws {
        let directory = folder()
        let writer = TreadmillHealthWriter(directory: directory, save: { _ in UUID() }, link: { _, _ in XCTFail() })
        let input = workout(effort: nil)
        try await writer.stage(input)
        let damaged = directory.appendingPathComponent(UUID().uuidString + ".plist")
        try Data([0, 1, 2]).write(to: damaged)
        let pending = try await writer.awaitingEffort()
        XCTAssertEqual(pending, [input])
        XCTAssertTrue(FileManager.default.fileExists(atPath: damaged.path))
    }

}
