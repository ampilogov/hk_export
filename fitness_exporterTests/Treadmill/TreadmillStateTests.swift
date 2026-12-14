import HealthKit
import XCTest
@testable import fitness_exporter

final class TreadmillStateTests: XCTestCase {
    private var state = TreadmillState()

    private func send(_ packet: TreadmillPacket, _ time: Double) {
        state.accept(packet, time: time, date: Date(timeIntervalSince1970: time))
    }

    private func main(_ speed: Double, _ time: Double, _ distance: Int = 0, _ elapsed: Int = 0) {
        send(.measurement(speed: speed, incline: 15, distance: distance, elapsed: elapsed, ascent: nil), time)
    }

    func test_capture_preservesSpeedDuringExtensionAndRejectsTruncation() {
        let data = Data([0x8c, 5, 0x60, 0, 0, 0, 0, 10, 0, 0xff, 0x7f, 0, 0, 255, 255, 255, 0, 5, 0])
        for length in 0..<data.count {
            XCTAssertNil(TreadmillPacket.decode("2ACD", data.prefix(length)))
        }
        XCTAssertEqual(TreadmillPacket.decode("2ACD", data),
                       .measurement(speed: 0.96, incline: 1, distance: 0, elapsed: 5, ascent: nil))
        XCTAssertEqual(TreadmillPacket.decode("2ACD", Data([1, 32, 29, 0, 0])), .steps(29))
        XCTAssertEqual(TreadmillPacket.decode("2ACD", Data([1, 32, 0, 1, 0])), .steps(256))
        main(3.86, 1)
        send(.steps(5), 1.2)
        XCTAssertEqual(state.reading?.speed, 3.86)
    }

    func test_pausedReconnect_decodesFitShowLiveAndSummaryIndependently() {
        var pause = Data([2,81,10,0,0,94,0,20,0,5,0,146,0,0,0,134,3])
        XCTAssertEqual(TreadmillPacket.decode("FFF1", pause), .vendorPause(146))
        pause[2] = 3
        XCTAssertNil(TreadmillPacket.decode("FFF1", pause))
        let summary = Data([2,82,0,94,0,20,0,5,0,117,0,1,105,3])
        XCTAssertEqual(TreadmillPacket.decode("FFF1", summary), .summary(117))
        send(.vendorPause(146), 0)
        main(0, 0.2, 32, 94)
        XCTAssertEqual(state.phase, .paused)
        XCTAssertNil(state.walk)
    }

    func test_resume_preservesWorkoutRegardlessOfCounterOrder() {
        for late in [false, true] {
            state = TreadmillState()
            send(.countdown, 0)
            main(0.96, 1)
            let id = state.walk?.id
            send(.steps(0), 1.1)
            for step in 1...29 {
                let t = Double(step + 1)
                main(0.96, t)
                send(.steps(step), t + 0.1)
            }
            main(0, 31, 0, 39)
            send(.paused, 31.2)
            send(.countdown, 35)
            if !late { send(.steps(58), 35.5) }
            main(0.96, 36, 0, 39)
            send(.steps(58), 36.1)
            for step in 1...88 {
                let t = 36 + Double(step) * 0.6
                main(0.96, t)
                send(.steps(step + 58), t + 0.1)
            }
            main(0, 89, 32, 94)
            send(.paused, 89.1)
            XCTAssertEqual(state.walk?.id, id)
        }
    }

    func test_stop_waitsForZeroAndPreservesTotalsAcrossResetAndDuplicateEvents() throws {
        main(3.6, 0)
        main(3.6, 1, 16, 20)
        send(.stopped, 1.1)
        XCTAssertTrue(state.halting)
        XCTAssertNotNil(state.walk)
        main(0, 2)
        send(.stopped, 2.1)
        XCTAssertNil(state.walk)
        let walk = try XCTUnwrap(state.completed)
        XCTAssertEqual(walk.distance, 16)
        XCTAssertEqual(walk.elapsed, 20)
        XCTAssertEqual(walk.integrated, 1.5, accuracy: 0.001)
        XCTAssertEqual(walk.climb, 1.5 * 15 / hypot(100,15), accuracy: 0.0001)
        main(3.6, 4)
        XCTAssertNotEqual(state.walk?.id, walk.id)
    }

    func test_recovery_preservesIdentityAndNeverIntegratesAnUnknownGap() throws {
        main(3.6, 1)
        main(3.6, 2)
        let id = state.walk?.id
        let checkpoint = try PropertyListEncoder().encode(XCTUnwrap(state.walk))
        state = TreadmillState()
        state.walk = try PropertyListDecoder().decode(TreadmillWalk.self, from: checkpoint)
        main(3.6, 900)
        main(3.6, 999)
        state.interrupted()
        main(3.6, 1100)
        XCTAssertEqual(state.walk?.id, id)
        XCTAssertEqual(state.walk?.integrated, 1)
        XCTAssertEqual(state.walk?.gaps, 2)
    }

    func test_reconnect_distinguishesRemoteRestartFromStaleCounters() throws {
        for restart in [true, false] {
            state = TreadmillState()
            main(3.6, 0, 400, 599)
            main(3.6, 1, 400, 600)
            let original = try XCTUnwrap(state.walk)
            state.interrupted()
            send(.countdown, 900)
            main(3.6, 903, 0, 5)
            send(.steps(421), 903.1)
            let next = TreadmillPacket.measurement(speed: 3.6, incline: 15,
                distance: restart ? 0 : 400, elapsed: restart ? 6 : 601, ascent: nil)
            let ended = state.accept(next, time: 904, date: Date(timeIntervalSince1970: 904))
            if restart {
                XCTAssertEqual(ended?.id, original.id)
                XCTAssertEqual(ended?.health, original.health)
                XCTAssertNotEqual(state.walk?.id, original.id)
                XCTAssertEqual(state.walk?.start, Date(timeIntervalSince1970: 903))
                XCTAssertEqual(state.walk?.distance, 0)
            } else {
                XCTAssertNil(ended)
                XCTAssertEqual(state.walk?.id, original.id)
                XCTAssertEqual(state.walk?.distance, 400)
            }
            XCTAssertEqual(state.walk?.integrated, 1)
        }
    }

    func test_steadySpeed_comparisonSeparatesQuantizedDistanceFromIntegral() throws {
        // Simulated half-second packets. Quantization is a hypothesis, not a firmware assertion.
        for tick in 0...3600 {
            let t = Double(tick) / 2
            let meters = 3.86 * t / 3.6
            let quantized = Int(floor(meters / 16.09344) * 16.09344)
            main(3.86, t, quantized, Int(t))
        }
        let walk = try XCTUnwrap(state.walk)
        XCTAssertEqual(walk.integrated, 1930, accuracy: 0.0001)
        XCTAssertEqual(walk.distance, 1915)
        XCTAssertLessThanOrEqual(state.history.count, 1200)
        XCTAssertEqual(state.history.chartDuration, 1800)
        XCTAssertEqual(state.history.first?.id, 0)
        XCTAssertEqual(state.history.last?.id, 1800)
        XCTAssertEqual(state.history.position(of: try XCTUnwrap(state.history.last)), 1)
        XCTAssertEqual(walk.intervals.count, 360)
        XCTAssertEqual(walk.intervals.compactMap(\.distance).reduce(0, +), 1930, accuracy: 0.001)
    }

    func test_adjustment_tracksPendingTargetUntilMeasuredOrOverridden() {
        main(1, 1)
        state.requested(.speed(3), at: 1)
        main(2, 2)
        XCTAssertTrue(state.adjustingSpeed)
        main(3, 3)
        XCTAssertFalse(state.adjustingSpeed)
        state.requested(.incline(0), at: 3)
        send(.targetGrade(5), 3.2)
        XCTAssertFalse(state.adjustingGrade)
        XCTAssertEqual(state.lastGradeTarget, 5)
    }

    func test_offlineClose_doesNotClaimTheBeltStopped() {
        main(1, 1)
        state.closeInterruptedWalk()
        XCTAssertNotNil(state.walk)
        state.interrupted()
        state.closeInterruptedWalk()
        XCTAssertNil(state.walk)
        XCTAssertEqual(state.phase, .unknown)
    }

    func test_pauseResetsGrade_resumeRequiresExplicitRestoreAndRetainsOneWorkout() throws {
        func packet(_ t: Double, _ speed: Double, _ grade: Double, _ elapsed: Int) {
            send(.measurement(speed: speed, incline: grade, distance: 0, elapsed: elapsed, ascent: nil), t)
        }
        packet(0, 0.96, 3, 0)
        let id = state.walk?.id
        packet(1, 0.96, 3, 1)
        state.requested(.pause, at: 1)
        packet(1.5, 0.8, 0, 2)
        packet(2, 0, 0, 2)
        XCTAssertEqual(state.phase, .coasting)
        send(.paused, 2.5)
        send(.countdown, 17)
        packet(20, 0.96, 0, 2)
        XCTAssertEqual(state.walk?.beforePause, .init(speed: 0.96, grade: 3))
        XCTAssertNil(state.lastGradeTarget)
        XCTAssertFalse(state.adjustingGrade)
        packet(21, 0.96, 0, 3)
        packet(22, 0, 0, 4)
        send(.stopped, 22.5)
        let walk = try XCTUnwrap(state.completed)
        XCTAssertEqual(walk.id, id)
        XCTAssertEqual(walk.activeSeconds, 4)
        XCTAssertGreaterThan(walk.integrated, 0)
        XCTAssertEqual(walk.distance, 0)
        var rated = walk.health
        rated.effort = 3
        let plan = try TreadmillHealthPlan(rated)
        XCTAssertEqual(plan.pauses.map(\.duration), [18])
        XCTAssertEqual(rated.intervals.compactMap(\.distance).reduce(0, +), walk.integrated, accuracy: 0.0001)
        XCTAssertEqual(rated.intervals.compactMap(\.elevation).reduce(0, +), walk.climb, accuracy: 0.0001)
    }

    func test_heartRate_acceptsAnySensorButSuppressesStaleOrDetachedReadings() {
        let date = Date(timeIntervalSince1970: 123)
        func reading(_ value: Int, _ supported: Bool?, _ detected: Bool?) -> TreadmillPulse? {
            let sample = HRSample(value: value, contactSupported: supported, contactDetected: detected,
                                  energyExpended: nil, rrIntervals: [])
            return TreadmillPulse(sample: sample, date: date)
        }
        XCTAssertEqual(reading(78, nil, nil)?.bpm, 78)
        XCTAssertEqual(reading(89, false, false)?.bpm, 89)
        XCTAssertNil(reading(0, false, nil))
        XCTAssertNil(reading(82, true, false))
        XCTAssertEqual(reading(88, true, true)?.isFresh(at: date + 4), true)
        XCTAssertEqual(reading(88, true, true)?.isFresh(at: date + 5), false)
    }

    func test_delayedWarmStartAndRelaunch_neverFeedStepsToHealth() throws {
        main(0.96, 0)
        send(.steps(0), 0.2)
        for t in 1...4 { main(0.96, Double(t)) }
        send(.steps(421), 4.1)
        send(.runningSteps(842), 4.2)
        let data = try PropertyListEncoder().encode(XCTUnwrap(state.walk))
        state = TreadmillState()
        state.walk = try PropertyListDecoder().decode(TreadmillWalk.self, from: data)
        main(0.96, 5)
        send(.steps(65535), 5.2)
        main(0, 6)
        send(.stopped, 6.2)
        let walk = try XCTUnwrap(state.completed)
        let plan = try TreadmillHealthPlan(walk.health)
        XCTAssertFalse(plan.samples.isEmpty)
        XCTAssertTrue(plan.samples.allSatisfy { $0.quantityType == HKQuantityType(.distanceWalkingRunning) })
        XCTAssertFalse(walk.health.preview.contains("steps"))
        send(.countdown, 7)
        XCTAssertNil(state.completed)
        XCTAssertTrue(state.history.isEmpty)
    }

    func test_ascent_limitsRiseWithoutChangingReportedGrade() {
        send(.measurement(speed: 3.6, incline: 0, distance: 0, elapsed: 0, ascent: nil), 0)
        main(3.6, 1)
        XCTAssertEqual(state.reading?.grade, 15)
        XCTAssertEqual(state.walk?.estimatedGrade, 2.5)
        for t in 2...6 { main(3.6, Double(t)) }
        XCTAssertEqual(state.walk?.estimatedGrade, 15)
        XCTAssertEqual(state.walk?.climb ?? 0, 0.447, accuracy: 0.002)
        state.interrupted()
        XCTAssertNil(state.walk?.estimatedGrade)
    }
}
