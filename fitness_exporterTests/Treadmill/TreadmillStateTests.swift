import HealthKit
import XCTest
@testable import fitness_exporter

final class TreadmillStateTests: XCTestCase {
    private var state = TreadmillState()

    override func setUp() {
        super.setUp()
        state.beginRecording(id: UUID())
    }

    private func send(_ packet: TreadmillPacket, _ time: Double) {
        state.accept(packet, time: time, date: Date(timeIntervalSince1970: time))
    }

    private func main(_ speed: Double, _ time: Double, _ distance: Int = 0, _ elapsed: Int = 0) {
        send(.measurement(speed: speed, incline: 15, distance: distance, elapsed: elapsed, ascent: nil), time)
    }

    @MainActor
    func test_launchLeavesBluetoothAndRecordingIdle() async {
        let session = TreadmillSession.shared
        XCTAssertFalse(session.recording)
        XCTAssertFalse(session.bluetooth.engaged)
        XCTAssertFalse(session.bluetooth.connected)
    }

    func test_presets_validateOrderingAndDeviceLimits() {
        let defaults = TreadmillPresets()
        XCTAssertEqual(defaults.tenths, [12, 15, 18, 21])
        XCTAssertEqual(TreadmillPresets(rawValue: defaults.rawValue), defaults)
        XCTAssertEqual(defaults.range(at: 0), 6...14)
        XCTAssertEqual(defaults.range(at: 3), 19...38)
        for bad in ["5,15,18,21", "12,15,18,39", "12,12,18,21", "11,13", "12,18,15,21"] {
            XCTAssertNil(TreadmillPresets(rawValue: bad))
        }
    }

    func test_remoteMovement_neverCreatesRecordingWithoutExplicitStart() throws {
        state = TreadmillState()
        send(.countdown, 0)
        main(1.2, 1)
        main(1.2, 2)
        XCTAssertEqual(state.phase, .walking)
        XCTAssertNil(state.recordingID)
        XCTAssertNil(state.walk)
        XCTAssertTrue(state.history.isEmpty)
        let id = UUID()
        state.beginRecording(id: id)
        main(1.2, 3)
        main(1.2, 4)
        XCTAssertEqual(state.walk?.id, id)
        XCTAssertEqual(state.walk?.activeSeconds, 1)
        main(0, 5)
        send(.stopped, 5.1)
        XCTAssertNil(state.recordingID)
        XCTAssertEqual(state.completed?.id, id)
        main(1, 6)
        main(1, 7)
        XCTAssertNil(state.walk)
    }

    func test_stationaryFallback_onlyRunsWithAmbiguousZeroSpeed() {
        let pause = Data([2,81,10,0,0,94,0,20,0,5,0,146,0,0,0,134,3])
        let idle = Data([2,81,0,81,3])
        XCTAssertNil(state.livePacket("FFF0", "FFF1", pause))
        main(0, 0)
        XCTAssertNil(state.livePacket("FFF0", "FFF1", idle))
        send(.countdown, 0.1)
        main(0, 0.5)
        XCTAssertNil(state.livePacket("FFF0", "FFF1", idle))
        main(1, 1)
        main(1, 1.5, 0, 1)
        XCTAssertNil(state.livePacket("FFF0", "FFF1", idle))
        main(0, 2, 0, 2)
        XCTAssertEqual(state.livePacket("FFF0", "FFF1", pause), .paused)
        XCTAssertNil(state.livePacket("FFF0", "FFF1", idle))
        XCTAssertNotNil(state.walk)
        send(.paused, 2.1)
        XCTAssertNil(state.livePacket("FFF0", "FFF1", idle))
        XCTAssertEqual(state.phase, .paused)
        XCTAssertNotNil(state.walk)
    }

    func test_capture_preservesSpeedDuringExtensionAndRejectsTruncation() {
        let data = Data([0x8c, 5, 0x60, 0, 0, 0, 0, 10, 0, 0xff, 0x7f, 0, 0, 255, 255, 255, 0, 5, 0])
        for length in 0..<data.count {
            XCTAssertNil(TreadmillPacket.decode("2ACD", data.prefix(length)))
        }
        XCTAssertEqual(TreadmillPacket.decode("2ACD", data),
                       .measurement(speed: 0.96, incline: 1, distance: 0, elapsed: 5, ascent: nil))
        XCTAssertNil(state.livePacket("1826", "2ACD", Data([1, 32, 29, 0, 0])))
    }

    func test_pausedReconnect_usesValidatedStationaryPauseOnly() throws {
        state = TreadmillState()
        main(0, 0.2, 32, 94)
        var pause = Data([2,81,10,0,0,94,0,20,0,5,0,146,0,0,0,134,3])
        send(try XCTUnwrap(state.livePacket("FFF0", "FFF1", pause)), 0.3)
        XCTAssertEqual(state.phase, .paused)
        XCTAssertNil(state.walk)
        pause[11] = 0
        XCTAssertNil(TreadmillPacket.decode("FFF1", pause))
    }

    func test_finishDuringStart_disarmsBeforeLaterRemoteMovement() {
        send(.countdown, 0)
        main(0, 0.5)
        state.requested(.stop, at: 0.6)
        main(0.96, 1, 0, 1)
        send(.stopped, 1.1)
        XCTAssertEqual(state.reading?.speed, 0.96)
        XCTAssertNotNil(state.recordingID)
        main(0, 2)
        XCTAssertNil(state.recordingID)
        main(1, 3)
        main(1, 4, 0, 1)
        XCTAssertNil(state.walk)
        XCTAssertNil(state.completed)
    }

    func test_remotePauseDuringStart_disarmsOnceStationaryInEitherOrder() {
        for pauseFirst in [true, false] {
            state.beginRecording(id: UUID())
            send(.countdown, 0)
            main(0.96, 0.5)
            if pauseFirst { send(.paused, 0.6) }
            main(0, 1)
            if !pauseFirst { send(.paused, 1.1) }
            XCTAssertNil(state.recordingID)
            send(.countdown, 2)
            main(1, 3)
            main(1, 4, 0, 1)
            XCTAssertNil(state.walk)
            XCTAssertNil(state.completed)
        }
    }

    func test_finishDuringStart_ignoresInterveningPause() {
        main(0, 0)
        state.requested(.stop, at: 0.1)
        send(.paused, 0.2)
        XCTAssertNotNil(state.recordingID)
        send(.stopped, 0.3)
        XCTAssertNil(state.recordingID)
        XCTAssertNil(state.completed)
    }

    func test_countdownWithRepeatedTargetSpeed_waitsForClock() throws {
        send(.countdown, 0)
        for n in 0...5 { main(0.96, Double(n) / 2) }
        XCTAssertNil(state.walk)
        send(.countdown, 3)
        main(0.96, 3.03)
        main(0.96, 3.51)
        main(0.96, 4.01, 0, 1)
        let walk = try XCTUnwrap(state.walk)
        XCTAssertEqual(walk.activeSeconds, 0.5, accuracy: 0.001)
    }

    func test_countdownSpeedPulse_doesNotCreateAWorkoutOrEffortPrompt() throws {
        // Production trace. A 183 ms speed pulse was followed by idle during startup.
        main(0, 0)
        send(.countdown, 0.600)
        main(0.96, 0.634)
        XCTAssertEqual(state.phase, .countdown)
        XCTAssertNil(state.walk)
        XCTAssertNil(state.livePacket("FFF0", "FFF1", Data([2, 81, 0, 81, 3])))
        main(0, 0.817)
        XCTAssertNil(state.completed)
        XCTAssertNil(state.walk)
        send(.countdown, 3.840)
        main(0.96, 10.351)
        main(0.96, 10.832, 0, 1)
        let walk = try XCTUnwrap(state.walk)
        XCTAssertEqual(walk.start, Date(timeIntervalSince1970: 10.351))
        XCTAssertEqual(walk.activeSeconds, 0.481, accuracy: 0.001)
        main(0, 11.3)
        send(.stopped, 11.5)
        XCTAssertEqual(state.completed?.id, walk.id)
    }

    func test_unconfirmedMotion_doesNotSurviveDisconnectOrLongGap() {
        main(1, 1)
        main(1, 4)
        XCTAssertNil(state.walk)
        state.interrupted()
        main(1, 4.5)
        XCTAssertNil(state.walk)
        main(1, 5)
        XCTAssertEqual(state.walk?.activeSeconds, 0.5)
    }

    func test_stop_waitsForZeroAndPreservesTotalsAcrossResetAndDuplicateEvents() throws {
        main(3.6, 0)
        main(3.6, 1, 16, 20)
        send(.stopped, 1.1)
        XCTAssertTrue(state.halting)
        send(.paused, 1.2) // A late pause must not override Stop.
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
        main(3.6, 4.5)
        XCTAssertNil(state.walk)
        XCTAssertNil(state.recordingID)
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

    func test_counterResetAfterInterruption_cannotAllocateAnotherWorkout() throws {
        main(3.6, 0, 400, 599)
        main(3.6, 1, 400, 600)
        let id = try XCTUnwrap(state.walk?.id)
        state.interrupted()
        main(3.6, 903, 0, 5)
        main(3.6, 904, 0, 6)
        XCTAssertTrue(state.requiresManualEnd)
        XCTAssertEqual(state.walk?.integrated, 1)
        XCTAssertEqual(state.walk?.id, id)
        XCTAssertTrue(state.walk?.partial == true)
        XCTAssertNil(state.completed)
        state.endRecording()
        XCTAssertEqual(state.completed?.id, id)
        XCTAssertNil(state.recordingID)
    }

    func test_resetWhileDisconnected_neverAttachesALaterRemoteWalkEvenAfterRelaunch() throws {
        main(3.6, 1, 0, 1)
        main(3.6, 2, 0, 2)
        state.interrupted()
        main(0, 3, 0, 0)
        XCTAssertTrue(state.requiresManualEnd)
        let saved = try PropertyListEncoder().encode(XCTUnwrap(state.walk))
        state = TreadmillState()
        state.walk = try PropertyListDecoder().decode(TreadmillWalk.self, from: saved)
        send(.countdown, 100)
        main(3.6, 110, 0, 10)
        main(3.6, 111, 0, 11)
        XCTAssertTrue(state.requiresManualEnd)
        XCTAssertNil(state.completed)
        state.endRecording()
        XCTAssertEqual(state.completed?.activeSeconds, 1)
        XCTAssertEqual(state.completed?.elapsed, 2)
    }

    func test_reconnectWithStopAndMissingCounters_cannotMaskARestart() {
        main(3.6, 0, 16, 25)
        main(3.6, 1, 16, 26)
        state.interrupted()
        send(.stopped, 10)
        send(.measurement(speed: 3.6, incline: 0, distance: nil, elapsed: nil, ascent: nil), 10.5)
        XCTAssertNil(state.reading)
        main(3.6, 11, 0, 1)
        main(3.6, 12, 0, 2)
        XCTAssertTrue(state.requiresManualEnd)
        XCTAssertEqual(state.walk?.integrated, 1)
    }

    func test_reconnectDuringStop_waitsForZeroEvenWhenStatusArrivesFirst() {
        main(3.6, 0, 16, 25)
        main(3.6, 1, 16, 26)
        state.interrupted()
        send(.stopped, 10)
        main(0.96, 10.5, 16, 27)
        XCTAssertTrue(state.halting)
        main(0, 11, 0, 0)
        XCTAssertNil(state.recordingID)
        XCTAssertEqual(state.completed?.elapsed, 27)
    }

    func test_reconnectToPauseWithIntactCounters_canResume() {
        main(3.6, 0, 16, 25)
        main(3.6, 1, 16, 26)
        state.interrupted()
        main(0, 10, 16, 26)
        send(.paused, 10.1)
        XCTAssertFalse(state.requiresManualEnd)
        XCTAssertEqual(state.phase, .paused)
        send(.countdown, 20)
        main(3.6, 21, 16, 26)
        main(3.6, 22, 16, 27)
        XCTAssertEqual(state.walk?.activeSeconds, 2)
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
        main(1, 1.5)
        state.interrupted()
        state.endRecording()
        XCTAssertNil(state.walk)
        XCTAssertEqual(state.phase, .unknown)
    }

    func test_pauseResetsGrade_resumeRequiresExplicitRestoreAndRetainsOneWorkout() throws {
        func packet(_ t: Double, _ speed: Double, _ grade: Double, _ elapsed: Int) {
            send(.measurement(speed: speed, incline: grade, distance: 0, elapsed: elapsed, ascent: nil), t)
        }
        packet(0, 0.96, 3, 0)
        packet(1, 0.96, 3, 1)
        let id = try XCTUnwrap(state.walk?.id)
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
        XCTAssertNil(state.livePacket("1826", "2ACD", Data([1,32,0,0,0])))
        for t in 1...4 { main(0.96, Double(t)) }
        XCTAssertNil(state.livePacket("1826", "2ACD", Data([1,32,165,1,0])))
        let data = try PropertyListEncoder().encode(XCTUnwrap(state.walk))
        state = TreadmillState()
        state.walk = try PropertyListDecoder().decode(TreadmillWalk.self, from: data)
        main(0.96, 5)
        XCTAssertNil(state.livePacket("1826", "2ACD", Data([1,32,255,255,0])))
        main(0, 6)
        send(.stopped, 6.2)
        let walk = try XCTUnwrap(state.completed)
        let plan = try TreadmillHealthPlan(walk.health)
        XCTAssertFalse(plan.samples.isEmpty)
        XCTAssertTrue(plan.samples.allSatisfy { $0.quantityType == HKQuantityType(.distanceWalkingRunning) })
        XCTAssertFalse(walk.health.preview.contains("steps"))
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
