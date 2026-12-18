import Combine
import CryptoKit
import SwiftUI
import UserNotifications
import XCTest
import zlib
@testable import fitness_exporter

final class SensorBagCompatibilityTests: XCTestCase {
    func test_v1Serialization_matchesGoldenBytes() throws {
        let events: [SensorEvent] = [
            SensorEvent(
                timestamp: Date(timeIntervalSince1970: 1.5),
                data: .hrSamples(
                    HRSamples(
                        samples: [
                            HRSample(
                                value: 61,
                                contactSupported: true,
                                contactDetected: true,
                                energyExpended: 7,
                                rrIntervals: [0.98, 1.02]
                            )
                        ]
                    )
                )
            ),
            SensorEvent(
                timestamp: Date(timeIntervalSince1970: 2.5),
                data: .ecgSamples(
                    ECGSamples(
                        samples: [
                            ECGSample(timestamp: 100, voltage: -12),
                            ECGSample(timestamp: 104, voltage: 34),
                        ]
                    )
                )
            ),
            SensorEvent(
                timestamp: Date(timeIntervalSince1970: 3.5),
                data: .accSamples(
                    AccSamples(
                        samples: [
                            AccSample(timestamp: 200, x: 1, y: -2, z: 3),
                            AccSample(timestamp: 204, x: -4, y: 5, z: -6),
                        ]
                    )
                )
            ),
            SensorEvent(
                timestamp: Date(timeIntervalSince1970: 4.5),
                data: .battery(BatterySample(level: 87))
            ),
            SensorEvent(
                timestamp: Date(timeIntervalSince1970: 5.5),
                data: .custom("checkpoint")
            ),
        ]

        let actual = SensorBag()._serializeV1(events)
        let expected = try XCTUnwrap(
            Data(
                base64Encoded:
                    "AQAAAAUAAAAAAAAAAAD4PwEAAAABAAAAPQAAAAIAAABcj8L1KFzvP1K4HoXrUfA/AAAAAAAABEACAAAAAgAAAGQAAAAAAAAAaAAAAAAAAAD0/yIAAAAAAAAADEADAAAAAgAAAMgAAAAAAAAAzAAAAAAAAAABAP7/AwD8/wUA+v8AAAAAAAASQAQAAABXAAAAAAAAAAAAFkAHAAAACgAAAGNoZWNrcG9pbnQ="
            ))
        XCTAssertEqual(actual, expected, actual.base64EncodedString())
    }

    func test_v1ECGWindow_reconstructsWallTimesWithoutChangingFileFormat() throws {
        let receivedAt = Date(timeIntervalSince1970: 100)
        let events = [
            SensorEvent(
                timestamp: receivedAt,
                data: .ecgSamples(
                    ECGSamples(
                        samples: [
                            ECGSample(timestamp: 1_000_000_000, voltage: -12),
                            ECGSample(timestamp: 1_004_000_000, voltage: 8),
                            ECGSample(timestamp: 1_008_000_000, voltage: 34),
                        ]
                    )
                )
            )
        ]
        let data = SensorBag()._serializeV1(events)

        let points = try SensorBagPersistence.decodeECGPoints(
            from: data,
            in: receivedAt.addingTimeInterval(-0.02)...receivedAt
        )

        XCTAssertEqual(points.map(\.voltage), [-12, 8, 34])
        let offsets = points.map { $0.timestamp.timeIntervalSince(receivedAt) }
        XCTAssertEqual(offsets.count, 3)
        XCTAssertEqual(offsets[0], -0.008, accuracy: 0.000_001)
        XCTAssertEqual(offsets[1], -0.004, accuracy: 0.000_001)
        XCTAssertEqual(offsets[2], 0, accuracy: 0.000_001)
    }

    func test_liveECGPoints_useTheSameWallClockMappingAsSavedData() {
        let receivedAt = Date(timeIntervalSince1970: 100)
        let event = SensorEvent(
            timestamp: receivedAt,
            data: .ecgSamples(
                ECGSamples(
                    samples: [
                        ECGSample(timestamp: 1_000_000_000, voltage: -12),
                        ECGSample(timestamp: 1_008_000_000, voltage: 34),
                    ]
                )
            )
        )

        let points = SensorBagPersistence.ecgPoints(from: event)

        XCTAssertEqual(points.map(\.voltage), [-12, 34])
        XCTAssertEqual(
            points[0].timestamp.timeIntervalSince(receivedAt),
            -0.008,
            accuracy: 0.000_001
        )
        XCTAssertEqual(
            points[1].timestamp.timeIntervalSince(receivedAt),
            0,
            accuracy: 0.000_001
        )
    }

    func test_ECGTimeline_ignoresBluetoothArrivalJitterAcrossPackets() throws {
        let receivedAt = Date(timeIntervalSince1970: 100)
        let events = [
            SensorEvent(
                timestamp: receivedAt,
                data: .ecgSamples(
                    ECGSamples(
                        samples: [
                            ECGSample(timestamp: 1_000_000_000, voltage: -12),
                            ECGSample(timestamp: 1_008_000_000, voltage: 8),
                        ]
                    )
                )
            ),
            SensorEvent(
                // The packet arrived 250 ms later even though its device clock
                // advanced only 16 ms from the preceding packet's final sample.
                timestamp: receivedAt.addingTimeInterval(0.25),
                data: .ecgSamples(
                    ECGSamples(
                        samples: [
                            ECGSample(timestamp: 1_016_000_000, voltage: 20),
                            ECGSample(timestamp: 1_024_000_000, voltage: 34),
                        ]
                    )
                )
            ),
        ]

        let points = try SensorBagPersistence.decodeECGPoints(
            from: SensorBag()._serializeV1(events),
            in: receivedAt.addingTimeInterval(-1)...receivedAt.addingTimeInterval(1)
        )

        XCTAssertEqual(points.map(\.voltage), [-12, 8, 20, 34])
        let offsets = points.map { $0.timestamp.timeIntervalSince(receivedAt) }
        XCTAssertEqual(offsets[0], -0.008, accuracy: 0.000_001)
        XCTAssertEqual(offsets[1], 0, accuracy: 0.000_001)
        XCTAssertEqual(offsets[2], 0.008, accuracy: 0.000_001)
        XCTAssertEqual(offsets[3], 0.016, accuracy: 0.000_001)

        var liveTimeline = SensorBagPersistence.ECGTimelineReconstructor()
        let livePoints = events.flatMap {
            SensorBagPersistence.ecgPoints(from: $0, timeline: &liveTimeline)
        }
        XCTAssertEqual(livePoints.map(\.voltage), points.map(\.voltage))
        for (live, saved) in zip(livePoints, points) {
            XCTAssertEqual(
                live.timestamp.timeIntervalSince(saved.timestamp),
                0,
                accuracy: 0.000_001
            )
        }
    }

    func test_heartRateGraphScale_convertsRRSecondsToBeatsPerMinute() {
        XCTAssertEqual(HeartRateGraphScale.beatsPerMinute(forRR: 1), 60)
        XCTAssertEqual(HeartRateGraphScale.beatsPerMinute(forRR: 0.5), 120)
        XCTAssertNil(HeartRateGraphScale.beatsPerMinute(forRR: 0))
        XCTAssertNil(HeartRateGraphScale.beatsPerMinute(forRR: .infinity))
        XCTAssertEqual(
            HeartRateGraphScale.axisTicks(minimum: 47, maximum: 113),
            [60, 80, 100]
        )

        let normalValues = Array(repeating: 70.0, count: 20) + [240]
        let displayRange = HeartRateGraphScale.displayRange(for: normalValues)
        XCTAssertTrue(displayRange.contains(70))
        XCTAssertTrue(displayRange.contains(240))
        XCTAssertGreaterThan(displayRange.upperBound, 240)
    }

    func test_heartRateGraphScale_visibleWindowDropsOffscreenOutlier() {
        let start = Date(timeIntervalSince1970: 1_000)
        let samples = [
            (timestamp: start.addingTimeInterval(1), bpm: 68.0),
            (timestamp: start.addingTimeInterval(2), bpm: 70.0),
            (timestamp: start.addingTimeInterval(3), bpm: 72.0),
            (timestamp: start.addingTimeInterval(20), bpm: 140.0)
        ]
        let visibleRange = HeartRateGraphScale.displayRange(
            for: samples,
            in: start...start.addingTimeInterval(10)
        )
        let rangeIncludingOutlier = HeartRateGraphScale.displayRange(
            for: samples,
            in: start...start.addingTimeInterval(30)
        )

        XCTAssertTrue(visibleRange.contains(68))
        XCTAssertTrue(visibleRange.contains(72))
        XCTAssertFalse(visibleRange.contains(140))
        XCTAssertTrue(rangeIncludingOutlier.contains(140))
        XCTAssertLessThan(
            visibleRange.upperBound - visibleRange.lowerBound,
            rangeIncludingOutlier.upperBound - rangeIncludingOutlier.lowerBound
        )
    }

    func test_heartRateGraphSamples_sortAndUseNewestDuplicateTimestamp() {
        let base = Date(timeIntervalSince1970: 1_000)
        let samples = [
            RRIntervalGraphModel.Sample(rr: 1.0, received: base.addingTimeInterval(2)),
            RRIntervalGraphModel.Sample(rr: 0.9, received: base),
            RRIntervalGraphModel.Sample(rr: 0.8, received: base.addingTimeInterval(1)),
            RRIntervalGraphModel.Sample(rr: 0.7, received: base.addingTimeInterval(1))
        ]

        let normalized = RRIntervalGraphModel.chronologicalSamples(samples)

        XCTAssertEqual(normalized.map(\.received), [
            base,
            base.addingTimeInterval(1),
            base.addingTimeInterval(2)
        ])
        XCTAssertEqual(normalized.map(\.rr), [0.9, 0.7, 1.0])
    }

    @MainActor
    func test_heartRateGraphWindow_advancesWithoutANewRRSample() {
        let base = Date(timeIntervalSince1970: 1_000)
        let model = RRIntervalGraphModel()
        model.replace(
            samples: [RRIntervalGraphModel.Sample(rr: 1, received: base)],
            lastPackageTime: base,
            windowEnd: base
        )

        model.prune(relativeTo: base.addingTimeInterval(model.window + 1))

        XCTAssertTrue(model.samples.isEmpty)
    }

    func test_signalTimeline_limitsHistoryAndECGRenderingRange() {
        XCTAssertEqual(SignalTimelineScale.clampedDuration(1), 2)
        XCTAssertEqual(SignalTimelineScale.clampedDuration(30), 30)
        XCTAssertEqual(SignalTimelineScale.clampedDuration(600), 600)
        XCTAssertEqual(SignalTimelineScale.clampedDuration(1800), 900)
        XCTAssertEqual(
            SignalTimelineScale.zoomedDuration(
                baseDuration: 30,
                magnification: 2
            ),
            15
        )
        XCTAssertEqual(
            SignalTimelineScale.zoomedDuration(
                baseDuration: 30,
                magnification: 0.5
            ),
            60
        )
        XCTAssertTrue(SignalTimelineScale.shouldRenderECG(visibleDuration: 30))
        XCTAssertTrue(SignalTimelineScale.shouldRenderECG(visibleDuration: 60))
        XCTAssertFalse(SignalTimelineScale.shouldRenderECG(visibleDuration: 61))

        let start = Date(timeIntervalSince1970: 120)
        let ticks = SignalTimelineScale.timeTicks(
            in: start...start.addingTimeInterval(30)
        )
        XCTAssertTrue((3...5).contains(ticks.count))
    }

    func test_signalTimeline_resumesLiveFollowAtNewestEdge() {
        let latest = Date(timeIntervalSince1970: 1_000)

        XCTAssertTrue(
            SignalTimelineScale.shouldFollowLatest(
                proposedEnd: latest,
                latest: latest,
                visibleDuration: 30
            )
        )
        XCTAssertTrue(
            SignalTimelineScale.shouldFollowLatest(
                proposedEnd: latest.addingTimeInterval(10),
                latest: latest,
                visibleDuration: 30
            )
        )
        XCTAssertTrue(
            SignalTimelineScale.shouldFollowLatest(
                proposedEnd: latest.addingTimeInterval(-0.5),
                latest: latest,
                visibleDuration: 30
            )
        )
        XCTAssertFalse(
            SignalTimelineScale.shouldFollowLatest(
                proposedEnd: latest.addingTimeInterval(-1),
                latest: latest,
                visibleDuration: 30
            )
        )
        XCTAssertNil(
            SignalTimelineScale.resolvedPausedEnd(
                proposedEnd: latest.addingTimeInterval(10),
                latest: latest,
                visibleDuration: 30
            )
        )
        XCTAssertEqual(
            SignalTimelineScale.resolvedPausedEnd(
                proposedEnd: latest.addingTimeInterval(-1),
                latest: latest,
                visibleDuration: 30
            ),
            latest.addingTimeInterval(-1)
        )
    }

    func test_rrBeatTimeline_usesRRSpacingInsteadOfBluetoothArrivalJitter() {
        let base = Date(timeIntervalSince1970: 1_000)
        var timeline = RRBeatTimelineReconstructor()

        let first = timeline.append(intervals: [1], receivedAt: base)
        let second = timeline.append(
            intervals: [1, 0.8],
            receivedAt: base.addingTimeInterval(2.4)
        )
        let samples = first + second

        XCTAssertEqual(samples.count, 3)
        XCTAssertEqual(
            samples[1].received.timeIntervalSince(samples[0].received),
            1,
            accuracy: 0.000_001
        )
        XCTAssertEqual(
            samples[2].received.timeIntervalSince(samples[1].received),
            0.8,
            accuracy: 0.000_001
        )
        XCTAssertFalse(samples[1].beginsNewSegment)
        XCTAssertFalse(samples[2].beginsNewSegment)
    }

    func test_rrBeatTimeline_breaksTheLineAfterAGenuineStreamGap() {
        let base = Date(timeIntervalSince1970: 1_000)
        var timeline = RRBeatTimelineReconstructor()
        _ = timeline.append(intervals: [1], receivedAt: base)

        let afterGap = timeline.append(
            intervals: [1],
            receivedAt: base.addingTimeInterval(10)
        )

        XCTAssertEqual(afterGap.count, 1)
        XCTAssertEqual(afterGap[0].received, base.addingTimeInterval(10))
        XCTAssertTrue(afterGap[0].beginsNewSegment)
    }

    private final class TestHeartRateSensor: BluetoothManager {
        var ready = false
        var connectionAttempts: [String] = []
        var link = BluetoothConnectionStateMachine()
        var restarted: [SensorStreamKind] = []
        var reconnects = 0
        override var connectionState: BluetoothConnectionStateMachine { link }
        override func restartStream(_ stream: SensorStreamKind, reason: String) { restarted.append(stream) }
        override func reconnectStalledPolar() { reconnects += 1 }

        let events = PassthroughSubject<BluetoothLifecycleEvent, Never>()
        let packets = PassthroughSubject<SensorEvent, Never>()

        override var sensorPublisher: AnyPublisher<SensorEvent, Never> {
            packets.eraseToAnyPublisher()
        }

        override var lifecyclePublisher: AnyPublisher<BluetoothLifecycleEvent, Never> {
            events.eraseToAnyPublisher()
        }
        override var isReadyForRecording: Bool { ready }
        override func connect(to device: RememberedDevice) { connectionAttempts.append(device.id) }
        override func disconnect() { isConnected = false }
    }

    @MainActor
    func test_orthostaticCountdown_doesNotRestartContinuousCaptureOrSurviveStop() throws {
        let defaults = UserDefaults.standard
        let deviceID = UUID().uuidString
        let keys = [
            UserDefaultsKeys.LAST_HRV_DEVICE, UserDefaultsKeys.HRV_REMEMBERED_DEVICES,
            UserDefaultsKeys.CONTINUOUS_RECORDING_DEVICE, UserDefaultsKeys.ACTIVE_CONTINUOUS_RECORDING,
            UserDefaultsKeys.HRV_RR_RESUME_AT
        ]
        let oldValues = keys.map { defaults.object(forKey: $0) }
        defer {
            for (key, value) in zip(keys, oldValues) { defaults.set(value, forKey: key) }
        }
        let sensor = BluetoothManager.RememberedDevice(id: deviceID, name: "Test sensor", lastSeen: Date())
        defaults.set(try JSONEncoder().encode([sensor]), forKey: UserDefaultsKeys.HRV_REMEMBERED_DEVICES)
        defaults.set(deviceID, forKey: UserDefaultsKeys.LAST_HRV_DEVICE)
        defaults.set(deviceID, forKey: UserDefaultsKeys.CONTINUOUS_RECORDING_DEVICE)
        let manager = TestHeartRateSensor()
        let owner = HRVSessionOwner(manager: manager)
        let recorder = owner.continuousRecorder
        defer { recorder.stop() }
        XCTAssertEqual(manager.connectionAttempts, [deviceID])
        XCTAssertTrue(recorder.waitingToResume)
        XCTAssertTrue(owner.recordingActive)
        XCTAssertFalse(recorder.isRunning)
        let test = OrthostaticProtocol(warmup: 2, laying: 60, standing: 60)
        recorder.startOrthostaticTest(test, graph: owner.eventBridge.graphModel)
        XCTAssertNil(recorder.orthostatic.test)

        manager.isConnected = true
        manager.events.send(.connected(generation: 1))
        let start = try XCTUnwrap(recorder.captureStart)
        XCTAssertFalse(recorder.waitingToResume)
        XCTAssertFalse(recorder.canStartOrthostaticTest)
        manager.ready = true
        manager.events.send(.streamReady(.hr, generation: 1))
        var exports = 0
        recorder.startOrthostaticTest(test, graph: owner.eventBridge.graphModel) { exports += 1 }
        XCTAssertNotNil(recorder.orthostatic.test)
        XCTAssertFalse(recorder.canStartOrthostaticTest)
        recorder.orthostatic.cancel()
        XCTAssertEqual(exports, 0)
        XCTAssertTrue(recorder.canStartOrthostaticTest)
        XCTAssertEqual(recorder.captureStart, start)
        XCTAssertTrue(owner.recordingActive)
        XCTAssertEqual(defaults.string(forKey: UserDefaultsKeys.CONTINUOUS_RECORDING_DEVICE), deviceID)

        recorder.startOrthostaticTest(test, graph: owner.eventBridge.graphModel)
        recorder.stop()
        XCTAssertNil(recorder.orthostatic.test)
        XCTAssertFalse(owner.recordingActive)
        XCTAssertNil(defaults.string(forKey: UserDefaultsKeys.CONTINUOUS_RECORDING_DEVICE))
        manager.events.send(.streamReady(.hr, generation: 2))
        recorder.resumeIfRequested()
        XCTAssertFalse(recorder.isRunning)
        XCTAssertFalse(recorder.waitingToResume)
        XCTAssertEqual(manager.connectionAttempts, [deviceID])
    }

    private func temporaryRecordingFiles() -> ContinuousBagFiles {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        let keys = [
            UserDefaultsKeys.LAST_HRV_DEVICE, UserDefaultsKeys.HRV_REMEMBERED_DEVICES,
            UserDefaultsKeys.CONTINUOUS_RECORDING_DEVICE, UserDefaultsKeys.ACTIVE_CONTINUOUS_RECORDING,
            UserDefaultsKeys.HRV_RR_RESUME_AT
        ]
        let previous = keys.map { UserDefaults.standard.object(forKey: $0) }
        addTeardownBlock {
            for (key, value) in zip(keys, previous) { UserDefaults.standard.set(value, forKey: key) }
            try? FileManager.default.removeItem(at: root)
        }
        SensorBagPersistence.resumeOrdinaryRRAt = nil
        return ContinuousBagFiles(documents: root)
    }

    @MainActor
    func test_lyingRR_relaunchDefersOrdinaryImportsUntilStop() async throws {
        let files = temporaryRecordingFiles()
        let start = Date()
        let recorder = SensorBagRecorder()
        let sample = HRSample(
            value: 60, contactSupported: nil, contactDetected: nil,
            energyExpended: nil, rrIntervals: [1]
        )
        _ = recorder.transition(to: .preLaying, at: start.addingTimeInterval(-2))
        _ = recorder.transition(to: .laying, at: start)
        recorder.record(SensorEvent(
            timestamp: start.addingTimeInterval(1), data: .hrSamples(HRSamples(samples: [sample]))
        ))
        let prompt = start.addingTimeInterval(2)
        XCTAssertNil(recorder.transition(to: .waitingForStanding, at: prompt).closed)
        let live = try XCTUnwrap(SensorBagPersistence.LyingWindow(recorder.snapshot()))
        try files.checkpoint(recorder.currentBag())
        let recovered = try files.recover()
        let url = try XCTUnwrap(recovered.first)
        XCTAssertEqual(url.deletingLastPathComponent().lastPathComponent, "orthostatic")
        XCTAssertTrue(ContinuousBagFiles.isTestFile(url))
        XCTAssertEqual(try files.recover(), [url])
        SensorBagPersistence.resumeOrdinaryRRAt = prompt.addingTimeInterval(ContinuousRecorder.fileInterval)

        var submitted: [String] = []
        let lyingReady = expectation(description: "Lying series recovered immediately")
        let restReady = expectation(description: "Remainder released at Stop")
        let writer = ContinuousRecorder(manager: TestHeartRateSensor(), files: files) {
            source, _, mode, complete in
            XCTAssertEqual(mode, .recovery)
            switch source {
            case .lying(let window):
                XCTAssertEqual(window.series.syncPrefix, live.series.syncPrefix)
                submitted.append("lying")
                complete(.alreadyPresent)
                lyingReady.fulfill()
            case .file(let file):
                XCTAssertEqual(file, url)
                submitted.append("file")
                complete(.imported)
                restReady.fulfill()
            }
        }
        writer.recoverPendingFiles()
        await fulfillment(of: [lyingReady], timeout: 3)
        XCTAssertEqual(submitted, ["lying"])
        XCTAssertEqual(writer.lyingRRStatus, .ready)
        writer.stop()
        await fulfillment(of: [restReady], timeout: 3)
        XCTAssertEqual(submitted, ["lying", "file"])
        XCTAssertNil(SensorBagPersistence.resumeOrdinaryRRAt)
    }

    private func packet(at date: Date, rr: Double = 0.8) -> SensorEvent {
        let sample = HRSample(
            value: 75, contactSupported: nil, contactDetected: nil, energyExpended: nil, rrIntervals: [rr]
        )
        return SensorEvent(timestamp: date, data: .hrSamples(HRSamples(samples: [sample])))
    }

    @MainActor
    func test_resume_recordsFromFirstPacketWhileAStreamIsSilent() async throws {
        let files = temporaryRecordingFiles()
        let defaults = UserDefaults.standard
        let device = BluetoothManager.RememberedDevice(id: UUID().uuidString, name: "Polar H10", lastSeen: Date())
        defaults.set(try JSONEncoder().encode([device]), forKey: UserDefaultsKeys.HRV_REMEMBERED_DEVICES)
        defaults.set(device.id, forKey: UserDefaultsKeys.LAST_HRV_DEVICE)
        defaults.set(device.id, forKey: UserDefaultsKeys.CONTINUOUS_RECORDING_DEVICE)
        let manager = TestHeartRateSensor()
        let saved = expectation(description: "Both sides of the interruption saved")
        saved.expectedFulfillmentCount = 2
        var intervals: [Double] = []
        let writer = ContinuousRecorder(manager: manager, files: files) {
            source, _, _, complete in
            guard case .file(let url) = source else { return XCTFail("Expected a file") }
            do {
                let events = try SensorBagPersistence.decodeEventsFromBinary(Data(contentsOf: url))
                for event in events {
                    if case .hrSamples(let batch) = event.data {
                        intervals += batch.samples.flatMap(\.rrIntervals)
                    }
                }
            } catch { XCTFail(error.localizedDescription) }
            complete(.imported)
            saved.fulfill()
        }
        func send(_ event: BluetoothLifecycleEvent) {
            XCTAssertTrue(manager.link.handle(event))
            manager.isConnected = manager.link.isConnected
            manager.ready = manager.link.isReady
            manager.events.send(event)
        }
        func sendHealthyStreams(at date: Date, rr: Double) {
            manager.packets.send(packet(at: date, rr: rr))
            let sample = ECGSample(timestamp: 1, voltage: 5)
            manager.packets.send(SensorEvent(timestamp: date, data: .ecgSamples(ECGSamples(samples: [sample]))))
        }

        writer.resumeIfRequested()
        manager.link.requestConnection(requiredStreams: [.hr, .ecg, .acc])
        manager.packets.send(packet(at: Date()))
        send(.connected(generation: 1))
        let start = try XCTUnwrap(writer.captureStart)
        sendHealthyStreams(at: start, rr: 0.9)
        send(.streamReady(.hr, generation: 1))
        send(.streamReady(.ecg, generation: 1))
        XCTAssertFalse(writer.canStartOrthostaticTest)

        // The ACC subscription never produced a sample or a failure callback.
        for (seconds, rr) in [(15.0, 1.0), (30.0, 1.1), (45.0, 1.2)] {
            let now = start.addingTimeInterval(seconds)
            sendHealthyStreams(at: now, rr: rr)
            writer.checkStaleness(at: now)
        }
        XCTAssertEqual(manager.restarted, [.acc, .acc])
        XCTAssertEqual(manager.reconnects, 1)
        XCTAssertNotNil(writer.interruptionMessage)
        send(.disconnected(generation: 1, pairingError: false))
        send(.connected(generation: 2))
        let recovered = start.addingTimeInterval(46)
        sendHealthyStreams(at: recovered, rr: 1.3)
        send(.streamReady(.hr, generation: 2))
        send(.streamReady(.ecg, generation: 2))
        XCTAssertFalse(writer.canStartOrthostaticTest)
        let acc = AccSample(timestamp: 1, x: 0, y: 0, z: 1)
        manager.packets.send(SensorEvent(timestamp: recovered, data: .accSamples(AccSamples(samples: [acc]))))
        send(.streamReady(.acc, generation: 2))
        XCTAssertTrue(writer.canStartOrthostaticTest)
        XCTAssertNil(writer.interruptionMessage)
        XCTAssertEqual(writer.captureStart, start)
        writer.stop()
        await fulfillment(of: [saved], timeout: 3)
        XCTAssertEqual(intervals, [0.8, 0.9, 1.0, 1.1, 1.2, 1.3])
        manager.events.send(.connected(generation: 3))
        XCTAssertFalse(writer.isRunning)
    }

    @MainActor
    func test_manualStart_duringPartialConnectionExportsOnceAfterCountdown() async throws {
        let files = temporaryRecordingFiles()
        let manager = TestHeartRateSensor()
        manager.isConnected = true
        let exported = expectation(description: "One export at warmup")
        let saved = expectation(description: "One continuous file")
        let writer = ContinuousRecorder(manager: manager, files: files) {
            source, _, _, complete in
            guard case .file(let url) = source else { return XCTFail("Expected a file") }
            XCTAssertTrue(ContinuousBagFiles.isTestFile(url))
            XCTAssertEqual(url.deletingLastPathComponent().lastPathComponent, "orthostatic")
            complete(.imported)
            saved.fulfill()
        }
        writer.start()
        XCTAssertTrue(writer.isRunning)
        XCTAssertFalse(writer.canStartOrthostaticTest)
        manager.ready = true
        manager.events.send(.streamReady(.acc, generation: 1))
        XCTAssertTrue(writer.canStartOrthostaticTest)
        let start = writer.captureStart
        let test = OrthostaticProtocol(warmup: 60, laying: 60, standing: 60, now: Date().addingTimeInterval(-11))
        writer.startOrthostaticTest(test, graph: HRVEventBridge(manager: manager).graphModel) {
            exported.fulfill()
        }
        await fulfillment(of: [exported], timeout: 3)
        XCTAssertEqual(writer.orthostatic.test?.stage, .preLaying)
        writer.checkStaleness(at: Date().addingTimeInterval(301))
        XCTAssertEqual(writer.captureStart, start)
        writer.stop()
        await fulfillment(of: [saved], timeout: 3)
    }

    @MainActor
    func test_liveTest_publishesLyingBeforeClosingOneFileAndDefersRemainder() async throws {
        let files = temporaryRecordingFiles()
        let manager = TestHeartRateSensor()
        manager.isConnected = true
        manager.ready = true
        let published = expectation(description: "Immediate lying RR")
        let finished = expectation(description: "Countdown and test finished")
        let released = expectation(description: "Test file import after Stop")
        var prefix: String?
        var imported: URL?
        let writer = ContinuousRecorder(manager: manager, files: files) { source, _, mode, complete in
            XCTAssertEqual(mode, .newFile)
            switch source {
            case .lying(let window):
                // At the first HealthKit call, a relaunch must already recover this exact series.
                do {
                    let pending = files.documents.appendingPathComponent(".continuous-pending")
                    let urls = try FileManager.default.contentsOfDirectory(at: pending, includingPropertiesForKeys: nil)
                    let file = try XCTUnwrap(urls.first { $0.pathExtension == "partial" })
                    let events = try SensorBagPersistence.decodeEventsFromBinary(Data(contentsOf: file))
                    XCTAssertEqual(SensorBagPersistence.LyingWindow(events)?.series.syncPrefix, window.series.syncPrefix)
                } catch { XCTFail(error.localizedDescription) }
                XCTAssertNil(prefix)
                XCTAssertEqual(window.series.beats.count, 2)
                prefix = window.series.syncPrefix
                complete(.imported)
                published.fulfill()
            case .file(let url):
                XCTAssertNil(SensorBagPersistence.resumeOrdinaryRRAt)
                imported = url
                complete(.imported)
                released.fulfill()
            }
        }
        writer.start()
        defer { writer.stop() }
        let subscription = writer.orthostatic.$test.dropFirst().receive(on: DispatchQueue.main).sink { test in
            if test?.stage == .laying {
                manager.packets.send(self.packet(at: Date()))
            }
            if test == nil { finished.fulfill() }
        }
        defer { subscription.cancel() }
        // A zero standing duration exercises the real timers without a spoken prompt.
        let test = OrthostaticProtocol(warmup: 0, laying: 0.25, standing: 0, now: Date().addingTimeInterval(-11))
        writer.startOrthostaticTest(test, graph: HRVEventBridge(manager: manager).graphModel)
        await fulfillment(of: [published], timeout: 3)
        XCTAssertEqual(writer.lyingRRStatus, .ready)
        XCTAssertNotNil(writer.orthostatic.test)
        await fulfillment(of: [finished], timeout: 5)
        XCTAssertTrue(writer.isRunning)
        XCTAssertNil(imported)
        writer.stop()
        await fulfillment(of: [released], timeout: 3)
        let url = try XCTUnwrap(imported)
        XCTAssertEqual(url.deletingLastPathComponent().lastPathComponent, "orthostatic")
        XCTAssertEqual(try FileManager.default.contentsOfDirectory(atPath: url.deletingLastPathComponent().path).count, 1)
        let events = try SensorBagPersistence.decodeEventsFromBinary(Data(contentsOf: url))
        let saved = try XCTUnwrap(SensorBagPersistence.LyingWindow(events))
        XCTAssertEqual(saved.series.syncPrefix, prefix)
        XCTAssertEqual(events.compactMap { event -> HRVStage? in
            guard case .hrvStage(let stage) = event.data else { return nil }
            return stage
        }, [.preLaying, .laying, .waitingForStanding, .standing, .cooldown, .done])
    }

    func test_heartbeatPages_preserveEveryIntervalIncludingShortTail() {
        let beats = (0..<8).map { (Date(timeIntervalSince1970: Double($0)), $0 != 0) }
        let pages = SensorBagPersistence.heartbeatPages(beats, limit: 4)
        XCTAssertTrue(pages.allSatisfy { $0.count >= HRVConstants.MIN_HEARTBEATS && $0.count <= 4 })
        XCTAssertEqual(pages.flatMap { $0.dropFirst().map(\.0) }, beats.dropFirst().map(\.0))
    }

    func test_oneOrthostaticFile_preservesAllPacketsAndReusesPromptSyncKey() throws {
        let recorder = SensorBagRecorder()
        func at(_ seconds: Double) -> Date { Date(timeIntervalSince1970: 1000 + seconds) }
        func addPacket(_ seconds: Double) { recorder.record(packet(at: at(seconds), rr: 1)) }

        addPacket(0)
        let before = try XCTUnwrap(recorder.transition(to: .preLaying, at: at(1)).closed)
        addPacket(2)
        XCTAssertNil(recorder.transition(to: .laying, at: at(3)).closed)
        addPacket(4)
        addPacket(5)
        XCTAssertNil(recorder.transition(to: .waitingForStanding, at: at(6)).closed)
        let prompt = try XCTUnwrap(SensorBagPersistence.LyingWindow(recorder.snapshot()))
        addPacket(7)
        _ = recorder.transition(to: .standing, at: at(8))
        addPacket(9)
        addPacket(10)
        _ = recorder.transition(to: .cooldown, at: at(11))
        addPacket(12)
        let test = try XCTUnwrap(recorder.transition(to: .done, at: at(13)).closed)
        addPacket(14)
        let after = recorder.takeAndReset()

        let files = try [before, test, after].map { bag in
            try SensorBagPersistence.decodeEventsFromBinary(bag._serializeV1(bag.snapshot))
        }
        let stages = files.map { events in
            events.compactMap { event -> HRVStage? in
                guard case .hrvStage(let stage) = event.data else { return nil }
                return stage
            }
        }
        XCTAssertEqual(stages, [[], [.preLaying, .laying, .waitingForStanding, .standing, .cooldown, .done], []])
        XCTAssertEqual(
            files.flatMap { $0 }.filter { $0.recordingHealthStream == .hr }.map { $0.timestamp.timeIntervalSince(at(0)) },
            [0, 2, 4, 5, 7, 9, 10, 12, 14]
        )
        let series = SensorBagPersistence.rrSeries(
            from: files[1], profile: .orthostatic, fileHash: "final", fullTest: true
        )
        XCTAssertEqual(series.map(\.isLying), [false, true, false])
        XCTAssertEqual(series.map { $0.beats.filter(\.1).count }, [1, 2, 4])
        XCTAssertEqual(Set(series.map(\.syncPrefix)).count, 3)
        let lying = try XCTUnwrap(series.first(where: \.isLying))
        XCTAssertEqual(lying.syncPrefix, prompt.series.syncPrefix)
        XCTAssertEqual(lying.beats.map(\.0), prompt.series.beats.map(\.0))
        let metadata = SensorBagPersistence.heartbeatMetadata(syncIdentifier: "id", isLying: true)
        XCTAssertEqual(metadata["com.artemz.fitness_exporter.hrv.stage"] as? String, "laying")
        XCTAssertEqual(metadata["com.artemz.fitness_exporter.hrv.protocol"] as? String, "orthostatic")
        XCTAssertNil(SensorBagPersistence.heartbeatMetadata(
            syncIdentifier: "id", isLying: false
        )["com.artemz.fitness_exporter.hrv.stage"])
    }

    func test_heartbeatRecovery_rejectsAdjacentAndTaggedLegacyMatches() {
        let tagged = SensorBagPersistence.heartbeatMetadata(syncIdentifier: "different-file", isLying: false)
        XCTAssertFalse(SensorBagPersistence.canMatchLegacyHeartbeat(beatCount: 2, metadata: nil))
        XCTAssertFalse(SensorBagPersistence.canMatchLegacyHeartbeat(beatCount: 10, metadata: tagged))
        XCTAssertTrue(SensorBagPersistence.canMatchLegacyHeartbeat(beatCount: 10, metadata: nil))
    }

    func test_healthKitBackoff_usesOneBoundedDelayForAllPendingFiles() {
        var backoff = HealthKitImportBackoff()
        var now = Date()
        for delay: TimeInterval in [60, 120, 240, 480, 900, 900] {
            backoff.failed(at: now)
            for _ in 0..<288 { backoff.failed(at: now.addingTimeInterval(1)) }
            XCTAssertEqual(backoff.until, now.addingTimeInterval(delay))
            now = backoff.until
        }
    }

    @MainActor
    func test_healthKitRecovery_prioritizesOnlyTheCurrentTest() async throws {
        let files = temporaryRecordingFiles()
        let now = Date()
        SensorBagPersistence.resumeOrdinaryRRAt = now.addingTimeInterval(ContinuousRecorder.fileInterval)
        for prompt in [now.addingTimeInterval(-240), now] {
            let recorder = SensorBagRecorder()
            _ = recorder.transition(to: .preLaying, at: prompt.addingTimeInterval(-3))
            _ = recorder.transition(to: .laying, at: prompt.addingTimeInterval(-2))
            recorder.record(packet(at: prompt.addingTimeInterval(-1)))
            _ = recorder.transition(to: .waitingForStanding, at: prompt)
            let cancelled = try XCTUnwrap(recorder.transition(to: .cancelled, at: prompt).closed)
            _ = try files.finalize(cancelled, at: prompt)
        }
        let started = expectation(description: "Latest lying series is still saving")
        var finish: ((SensorBagPersistence.ImportResult) -> Void)?
        let writer = ContinuousRecorder(manager: TestHeartRateSensor(), files: files) {
            source, _, _, complete in
            guard case .lying(let window) = source else { return XCTFail("An ordinary import bypassed the hold") }
            XCTAssertEqual(window.prompt.timeIntervalSince(now), 0, accuracy: 0.001)
            finish = complete
            started.fulfill()
        }
        writer.recoverPendingFiles()
        await fulfillment(of: [started], timeout: 3)
        XCTAssertEqual(writer.lyingRRStatus, .saving)
        // An earlier save cannot update the status after the next stand prompt.
        SensorBagPersistence.resumeOrdinaryRRAt = now.addingTimeInterval(500)
        finish?(.imported)
        XCTAssertNotEqual(writer.lyingRRStatus, .ready)
    }

    func test_cancelledBeforePrompt_keepsEveryRRAsOrdinary() throws {
        let recorder = SensorBagRecorder()
        _ = recorder.transition(to: .preLaying, at: Date())
        recorder.record(packet(at: Date()))
        _ = recorder.transition(to: .laying, at: Date())
        recorder.record(packet(at: Date()))
        let bag = try XCTUnwrap(recorder.transition(to: .cancelled, at: Date()).closed)
        let series = SensorBagPersistence.rrSeries(
            from: bag.snapshot, profile: .orthostatic, fileHash: "cancelled", fullTest: true
        )
        XCTAssertEqual(series.map(\.isLying), [false])
        XCTAssertEqual(series.first?.beats.filter(\.1).count, 2)
        XCTAssertTrue(recorder.currentBag().isEmpty)
    }

    @MainActor
    func test_recovery_damagedPartialAndFinalizedFilesDoNotBlockHealthyBags() async throws {
        let files = temporaryRecordingFiles()
        let root = files.documents
        let bag = SensorBag()
        bag.addEvent(packet(at: Date()))
        let broken = try files.finalize(bag, at: Date(timeIntervalSince1970: 1))
        let brokenPartial = root.appendingPathComponent(".continuous-pending/broken.partial")
        let truncated = Data([1, 0, 0, 0])
        try truncated.write(to: broken)
        try truncated.write(to: brokenPartial)
        let good = SensorBag()
        good.addEvent(packet(at: Date()))
        try files.checkpoint(good)
        var failed: [URL] = []
        let recovered = try files.recover { url, _ in failed.append(url) }
        XCTAssertEqual(failed, [brokenPartial])
        XCTAssertEqual(recovered.count, 2)
        let saved = try XCTUnwrap(recovered.last)
        let delivered = expectation(description: "Healthy checkpoint recovered")
        let writer = ContinuousRecorder(manager: TestHeartRateSensor(), files: files) {
            source, _, _, complete in
            guard case .file(let url) = source else { return XCTFail("Expected a file") }
            XCTAssertEqual(url, saved)
            complete(.imported)
            delivered.fulfill()
        }
        writer.recoverPendingFiles()
        await fulfillment(of: [delivered], timeout: 3)
        // A second pass runs behind the successful receipt removal on the same serial queue.
        writer.recoverPendingFiles()
        let receipt = root.appendingPathComponent(".continuous-pending/\(saved.lastPathComponent).pending")
        for _ in 0..<100 where FileManager.default.fileExists(atPath: receipt.path) {
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(try files.recover(), [broken])
        XCTAssertEqual(try Data(contentsOf: brokenPartial), truncated)
        XCTAssertEqual(try Data(contentsOf: broken), truncated)
    }

    func test_partialBag_relaunchRecoversLatestCompletePrefixExactlyOnce() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let files = ContinuousBagFiles(documents: root)
        let recorder = SensorBagRecorder()
        recorder.markCustomEvent("first")
        try files.checkpoint(recorder.currentBag())
        recorder.markCustomEvent("second")
        let original = recorder.currentBag()
        try files.checkpoint(original)
        let expected = original._serializeV1(original.snapshot)
        recorder.markCustomEvent("not checkpointed")
        let recovered = try files.recover()
        XCTAssertEqual(recovered.count, 1)
        let url = try XCTUnwrap(recovered.first)
        XCTAssertEqual(url.pathExtension, "bin")
        XCTAssertEqual(url.deletingLastPathComponent().lastPathComponent, "continuous")
        XCTAssertEqual(try Data(contentsOf: url), expected)
        XCTAssertEqual(try files.recover(), [url])
        try files.complete(url)
        XCTAssertTrue(try files.recover().isEmpty)
        XCTAssertEqual(try Data(contentsOf: url), expected)
    }

    func test_partialBag_normalRotationReplacesCheckpointAndPreservesShortFiles() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let files = ContinuousBagFiles(documents: root)
        let recorder = SensorBagRecorder()
        recorder.markCustomEvent("first")
        try files.checkpoint(recorder.currentBag())
        recorder.markCustomEvent("tail")
        let date = Date(timeIntervalSince1970: 300)
        let firstBag = recorder.takeAndReset()
        let first = try files.finalize(firstBag, at: date)
        recorder.markCustomEvent("next")
        let second = try files.finalize(recorder.takeAndReset(), at: date)
        XCTAssertNotEqual(first, second)
        XCTAssertEqual(try Data(contentsOf: first), firstBag._serializeV1(firstBag.snapshot))
        XCTAssertEqual(Set(try files.recover()), [first, second])
        try files.complete(first)
        try files.complete(second)
        XCTAssertTrue(try files.recover().isEmpty)
        XCTAssertEqual(try FileManager.default.contentsOfDirectory(atPath: first.deletingLastPathComponent().path).count, 2)
    }

    @MainActor
    func test_orthostaticCountdown_cancelWritesNoMarkerEvenAcrossRotation() {
        let base = Date(timeIntervalSince1970: 290)
        let recorder = SensorBagRecorder()
        recorder.markCustomEvent("before", at: base)
        let guidance = OrthostaticHRV()
        guidance.start(OrthostaticProtocol(warmup: 2, laying: 60, standing: 60)) { stage, date, location in
            recorder.transition(to: stage, at: date, location: location).metrics
        }
        var test = OrthostaticProtocol(warmup: 2, laying: 60, standing: 60, now: base)
        XCTAssertNil(test.advance(at: base.addingTimeInterval(9.999)))
        XCTAssertEqual(recorder.takeAndReset().snapshot.count, 1)
        guidance.cancel()
        XCTAssertNil(guidance.test)
        XCTAssertNil(test.cancel())
        XCTAssertNil(test.advance(at: base.addingTimeInterval(10)))
        XCTAssertTrue(recorder.snapshot().isEmpty)
    }

    func test_orthostaticProtocol_waitsForConfirmationAndFinishesOnce() {
        let base = Date(timeIntervalSince1970: 0)
        var test = OrthostaticProtocol(warmup: 2, laying: 60, standing: 60, now: base)
        XCTAssertNil(test.advance(at: base, confirmStanding: true))
        XCTAssertEqual(test.advance(at: base.addingTimeInterval(10)), .preLaying)
        XCTAssertEqual(test.advance(at: base.addingTimeInterval(12)), .laying)
        XCTAssertEqual(test.advance(at: base.addingTimeInterval(72)), .waitingForStanding)
        var abandoned = test
        XCTAssertNil(abandoned.advance(at: base.addingTimeInterval(371)))
        XCTAssertEqual(abandoned.advance(at: base.addingTimeInterval(372)), .cancelled)
        XCTAssertNil(abandoned.advance(at: base.addingTimeInterval(373), confirmStanding: true))

        XCTAssertNil(test.advance(at: base.addingTimeInterval(80)))
        XCTAssertEqual(test.advance(at: base.addingTimeInterval(81), confirmStanding: true), .standing)
        XCTAssertNil(test.advance(at: base.addingTimeInterval(82), confirmStanding: true))
        XCTAssertEqual(test.advance(at: base.addingTimeInterval(141)), .cooldown)
        XCTAssertEqual(test.advance(at: base.addingTimeInterval(143)), .done)
        XCTAssertNil(test.advance(at: base.addingTimeInterval(144)))
        XCTAssertNil(test.cancel())
    }

    func test_orthostaticProtocol_zeroDurationsDoNotWaitForStanding() {
        let base = Date(timeIntervalSince1970: 0)
        let now = base.addingTimeInterval(10)
        var test = OrthostaticProtocol(warmup: 0, laying: 0, standing: 0, now: base)
        XCTAssertEqual(test.advance(at: now), .preLaying)
        XCTAssertEqual(test.advance(at: now), .laying)
        XCTAssertEqual(test.advance(at: now), .waitingForStanding)
        XCTAssertEqual(test.advance(at: now), .standing)
        XCTAssertEqual(test.advance(at: now), .cooldown)
        XCTAssertEqual(test.cancel(), .cancelled)
        XCTAssertNil(test.advance(at: now.addingTimeInterval(2)))
    }

    func test_orthostaticMeasurement_spansContinuousFilesWithoutDuplicatingPackets() throws {
        // Same timestamps and packets as the Overfit ingestion test.
        let recorder = SensorBagRecorder()
        func packet(_ second: TimeInterval, _ intervals: [Double]) {
            let sample = HRSample(
                value: 60, contactSupported: nil, contactDetected: nil,
                energyExpended: nil, rrIntervals: intervals
            )
            recorder.record(SensorEvent(
                timestamp: Date(timeIntervalSince1970: second),
                data: .hrSamples(HRSamples(samples: [sample]))
            ))
        }

        @discardableResult
        func mark(_ second: TimeInterval, _ stage: HRVStage) -> [HRVStage: StageMetrics]? {
            recorder.markHRVProtocolStage(stage, at: Date(timeIntervalSince1970: second))
        }

        packet(297, [1])
        mark(297, .preLaying)
        mark(298, .laying)
        packet(300, [1, 1.25, 0.75])
        let first = recorder.takeAndReset()
        packet(301, [1])
        mark(302, .waitingForStanding)
        packet(302, [1])
        packet(304, [1])
        mark(305, .standing)
        packet(306, [0.75, 0.75])
        mark(307, .cooldown)
        packet(307, [1])
        let metrics = try XCTUnwrap(mark(309, .done))
        packet(310, [1])
        let second = recorder.takeAndReset()
        let laying = try XCTUnwrap(metrics[.laying])
        XCTAssertEqual(laying.meanHR, 60)
        XCTAssertEqual(laying.rmssd, 1000 * sqrt(0.125), accuracy: 0.00001)
        XCTAssertEqual(metrics[.standing]?.meanHR, 80)
        XCTAssertEqual(metrics[.standing]?.rmssd, 0)
        let events = first.snapshot + second.snapshot
        XCTAssertEqual(events.count, 14)
        XCTAssertEqual(events.filter { $0.recordingHealthStream == .hr }.count, 8)
        XCTAssertEqual(
            events.compactMap { event -> HRVStage? in
                guard case .hrvStage(let stage) = event.data else { return nil }
                return stage
            },
            [.preLaying, .laying, .waitingForStanding, .standing, .cooldown, .done]
        )

        // Neither a cancelled test nor a later one can reuse the previous RR windows.
        mark(320, .preLaying)
        mark(321, .laying)
        packet(323, [1, 1])
        XCTAssertNil(mark(324, .cancelled))
        XCTAssertNil(mark(325, .done))
        recorder.markCustomEvent("still running")
        XCTAssertEqual(recorder.snapshot().count, 5)
        mark(330, .preLaying)
        mark(331, .laying)
        packet(332, [1])
        XCTAssertTrue(try XCTUnwrap(mark(333, .done)).isEmpty)
    }

    func test_ECGWindow_loadsAcrossFinalizedFilesAndPreservesBytes() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        var originals: [URL: Data] = [:]
        for (finalizedAt, timestamps) in [(300, [298]), (600, [594, 598, 599]), (900, [600, 601, 603, 605])] {
            let events = timestamps.map { timestamp in
                SensorEvent(
                    timestamp: Date(timeIntervalSince1970: Double(timestamp)),
                    data: .ecgSamples(ECGSamples(samples: [ECGSample(timestamp: 1, voltage: 42)]))
                )
            }
            let url = root.appendingPathComponent("\(finalizedAt).bin")
            let data = SensorBag()._serializeV1(events)
            try data.write(to: url)
            originals[url] = data
        }
        let points = try SensorBagPersistence.loadECGWindow(
            centeredAt: Date(timeIntervalSince1970: 598), halfWidth: 5, recordingDirectory: root
        )
        XCTAssertEqual(points.map { Int($0.timestamp.timeIntervalSince1970) }, [594, 598, 599, 600, 601, 603])
        for (url, original) in originals { XCTAssertEqual(try Data(contentsOf: url), original) }
    }

    func test_ECGTrace_highZoomAndIsolatedSamplesPaintVisiblePixels() throws {
        let start = Date(timeIntervalSince1970: 100)
        let samples = (0..<162).map { index in
            ECGPlotPoint(
                timestamp: start.addingTimeInterval(Double(index) / 130),
                voltage: Int16(sin(Double(index) / 10) * 100)
            )
        }
        for points in [samples, [ECGPlotPoint(timestamp: start.addingTimeInterval(0.5), voltage: 0)]] {
            let path = ECGTraceGeometry.path(
                for: points, in: start...start.addingTimeInterval(1.25), size: CGSize(width: 350, height: 260)
            )
            let context = try XCTUnwrap(CGContext(
                data: nil, width: 350, height: 260, bitsPerComponent: 8, bytesPerRow: 350 * 4,
                space: CGColorSpaceCreateDeviceRGB(), bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
            ))
            context.setStrokeColor(UIColor.green.cgColor)
            context.setLineWidth(1)
            context.setLineCap(.round)
            context.addPath(path.cgPath)
            context.strokePath()
            let pixels = try XCTUnwrap(context.data).assumingMemoryBound(to: UInt8.self)
            XCTAssertTrue((0..<(350 * 260)).contains { pixels[$0 * 4 + 3] > 0 })
        }
    }

    func test_ECGTrace_doesNotConnectAcrossMissingInterval() {
        let start = Date(timeIntervalSince1970: 100)
        let points = [0.0, 0.01, 1.0, 1.01].map {
            ECGPlotPoint(timestamp: start.addingTimeInterval($0), voltage: 0)
        }
        let path = ECGTraceGeometry.path(
            for: points, in: start...start.addingTimeInterval(2), size: CGSize(width: 350, height: 260)
        )
        var subpaths = 0
        path.cgPath.applyWithBlock { if $0.pointee.type == .moveToPoint { subpaths += 1 } }
        XCTAssertEqual(subpaths, 2)
    }

    func test_ECGTrace_sortsOutOfOrderPointsAndKeepsFixedYRange() {
        let start = Date(timeIntervalSince1970: 100)
        let points = [0.2, 0.0, 0.1].map {
            ECGPlotPoint(timestamp: start.addingTimeInterval($0), voltage: 50)
        }
        let path = ECGTraceGeometry.path(
            for: points,
            in: start...start.addingTimeInterval(0.2),
            size: CGSize(width: 200, height: 100),
            fixedYRange: -100...100
        )
        var linePoints: [CGPoint] = []
        path.cgPath.applyWithBlock {
            if $0.pointee.type == .addLineToPoint {
                linePoints.append($0.pointee.points[0])
            }
        }
        XCTAssertEqual(linePoints.map(\.x), [0, 100, 200])
        XCTAssertTrue(linePoints.allSatisfy { abs($0.y - 25) < 0.001 })
    }

    func test_ECGPlotBuffer_replacesOverlappingTailAndIgnoresStalePacket() {
        let start = Date(timeIntervalSince1970: 1_000)
        func point(_ offset: TimeInterval, _ voltage: Int16) -> ECGPlotPoint {
            ECGPlotPoint(timestamp: start.addingTimeInterval(offset), voltage: voltage)
        }
        var displayed = [point(0, 1), point(0.1, 2), point(0.2, 3)]
        ECGPlotBuffer.merge([point(0.25, 5), point(0.15, 4)], into: &displayed)
        XCTAssertEqual(displayed.map(\.voltage), [1, 2, 4, 5])
        ECGPlotBuffer.merge([point(0.05, 99)], into: &displayed)
        XCTAssertEqual(displayed.map(\.voltage), [1, 2, 4, 5])
    }

    func test_ECGExport_csvContainsOnlyVisibleECGSamples() throws {
        let start = Date(timeIntervalSince1970: 1_000)
        let points = [-5, 10, 20].enumerated().map { index, voltage in
            ECGPlotPoint(timestamp: start.addingTimeInterval(Double(index)), voltage: Int16(voltage))
        }
        let csv = try XCTUnwrap(String(
            data: ECGGraphExport.csv(
                for: points,
                in: start.addingTimeInterval(1)...start.addingTimeInterval(2)
            ),
            encoding: .utf8
        ))
        let rows = csv.split(separator: "\n")
        XCTAssertEqual(rows.count, 3)
        XCTAssertEqual(rows[0], "timestamp,voltage_uV")
        XCTAssertTrue(rows[1].hasSuffix(",10"))
        XCTAssertTrue(rows[2].hasSuffix(",20"))
        XCTAssertFalse(csv.contains(",-5"))
    }

    @MainActor
    func test_ECGExport_writesCSVAndPNGToSelectedDirectory() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let start = Date(timeIntervalSince1970: 1_000)
        let snapshot = SignalGraphSnapshot(
            heartRate: [HeartRatePlotPoint(
                timestamp: start,
                bpm: 70,
                beginsNewSegment: true
            )],
            ecg: [
                ECGPlotPoint(timestamp: start, voltage: -15),
                ECGPlotPoint(timestamp: start.addingTimeInterval(0.01), voltage: 20)
            ],
            stageMarkers: [],
            lastPackageTime: nil,
            latestSignalTime: start.addingTimeInterval(1),
            range: start...start.addingTimeInterval(1)
        )
        let files = try await ECGGraphExport.save(
            snapshot: snapshot,
            bookmark: ECGGraphExport.bookmark(for: root)
        )
        XCTAssertEqual(files.csv.deletingLastPathComponent().lastPathComponent, "ECG Exports")
        XCTAssertEqual(files.csv.deletingPathExtension().lastPathComponent,
                       files.png.deletingPathExtension().lastPathComponent)
        let csv = try XCTUnwrap(String(contentsOf: files.csv, encoding: .utf8))
        XCTAssertEqual(csv.split(separator: "\n").count, 3)
        XCTAssertNotNil(UIImage(data: try Data(contentsOf: files.png)))
    }

    func test_v1ECGWindow_rejectsTruncatedPayload() {
        let data = SensorBag()._serializeV1([
            SensorEvent(
                timestamp: Date(timeIntervalSince1970: 100),
                data: .ecgSamples(
                    ECGSamples(
                        samples: [ECGSample(timestamp: 1, voltage: 2)]
                    )
                )
            )
        ]).dropLast()

        XCTAssertThrowsError(
            try SensorBagPersistence.decodeECGPoints(
                from: Data(data),
                in: Date.distantPast...Date.distantFuture
            )
        )
    }

    func test_highVolumeRotation_preservesEveryDeliveredEventExactlyOnce() {
        let recorder = SensorBagRecorder()
        var completedBags: [SensorBag] = []
        let eventCount = 100_000

        for sequence in 0..<eventCount {
            recorder.record(
                SensorEvent(
                    timestamp: Date(timeIntervalSince1970: TimeInterval(sequence)),
                    data: .custom(String(sequence))
                ))
            if sequence % 137 == 136 {
                completedBags.append(recorder.takeAndReset())
            }
        }
        completedBags.append(recorder.takeAndReset())

        let recovered: [Int] = completedBags.flatMap { bag in
            bag.snapshot.compactMap { event in
                guard case .custom(let value) = event.data else { return nil }
                return Int(value)
            }
        }
        XCTAssertEqual(recovered, Array(0..<eventCount))
    }

    func test_sessionJournal_ignoresLateCompletionFromOlderSession() throws {
        let olderSessionID = UUID()
        let currentSessionID = UUID()
        defer { _ = RecordingSessionJournal.consumeInterruptedSession() }

        RecordingSessionJournal.begin(sessionID: olderSessionID, at: .distantPast)
        RecordingSessionJournal.begin(sessionID: currentSessionID, at: Date())
        RecordingSessionJournal.checkpoint(
            sessionID: olderSessionID,
            fileURL: URL(fileURLWithPath: "/tmp/old.bin"),
            at: Date()
        )
        RecordingSessionJournal.end(sessionID: olderSessionID)

        XCTAssertTrue(RecordingSessionJournal.hasActiveSession)
        let marker = try XCTUnwrap(
            RecordingSessionJournal.consumeInterruptedSession())
        XCTAssertEqual(marker.sessionID, currentSessionID)
        XCTAssertNil(marker.lastSavedFileName)
    }

    func test_fileListing_missingDirectoryReturnsExplicitError() {
        let missingDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)

        XCTAssertThrowsError(
            try UploadHelper.listFiles(in: missingDirectory)
        ) { error in
            guard case UploadCoreError.directoryListFailed(_) = error else {
                XCTFail("Unexpected error: \(error)")
                return
            }
        }
    }

    func test_connectionState_requiresEveryStreamAndRecoversAfterFailure() {
        var state = BluetoothConnectionStateMachine()
        state.requestConnection(requiredStreams: [.hr, .ecg, .acc])

        XCTAssertTrue(state.handle(.connected(generation: 1)))
        XCTAssertTrue(state.handle(.streamReady(.hr, generation: 1)))
        XCTAssertTrue(state.handle(.streamReady(.ecg, generation: 1)))
        XCTAssertFalse(state.isReady)

        XCTAssertTrue(state.handle(.streamReady(.acc, generation: 1)))
        XCTAssertTrue(state.isReady)

        XCTAssertTrue(
            state.handle(
                .streamFailed(.ecg, generation: 1, message: "test failure")
            )
        )
        XCTAssertEqual(state.phase, .degraded)
        XCTAssertFalse(state.isReady)

        XCTAssertTrue(state.handle(.streamReady(.ecg, generation: 1)))
        XCTAssertTrue(state.isReady)
    }

    func test_connectionState_ignoresCallbacksFromObsoleteGeneration() {
        var state = BluetoothConnectionStateMachine()
        state.requestConnection(requiredStreams: [.hr, .ecg, .acc])
        state.handle(.connected(generation: 1))
        state.handle(.disconnected(generation: 1, pairingError: false))
        state.handle(.connected(generation: 2))

        XCTAssertFalse(state.handle(.streamReady(.hr, generation: 1)))
        XCTAssertFalse(
            state.handle(
                .streamFailed(.acc, generation: 1, message: "late callback")
            )
        )
        XCTAssertEqual(state.generation, 2)
        XCTAssertTrue(state.readyStreams.isEmpty)

        state.requestDisconnect()
        XCTAssertFalse(state.handle(.connected(generation: 3)))
        XCTAssertEqual(state.phase, .idle)
        XCTAssertFalse(state.wantsConnection)
    }

    func test_connectionState_repeatedRecoveryNeedsAllStreamsAndStopWins() {
        var state = BluetoothConnectionStateMachine()
        state.requestConnection(requiredStreams: [.hr, .ecg, .acc])
        XCTAssertTrue(state.handle(.connected(generation: 1)))
        for stream in SensorStreamKind.allCases {
            XCTAssertTrue(state.handle(.streamReady(stream, generation: 1)))
        }
        XCTAssertTrue(state.isReady)

        XCTAssertTrue(
            state.handle(.disconnected(generation: 1, pairingError: false))
        )
        XCTAssertEqual(state.phase, .connecting)
        XCTAssertFalse(
            state.handle(.disconnected(generation: 1, pairingError: false))
        )

        XCTAssertTrue(state.handle(.connected(generation: 2)))
        XCTAssertTrue(state.handle(.streamReady(.hr, generation: 2)))
        XCTAssertTrue(state.handle(.streamReady(.ecg, generation: 2)))
        XCTAssertFalse(state.isReady)
        XCTAssertTrue(state.handle(.streamReady(.acc, generation: 2)))
        XCTAssertTrue(state.isReady)

        XCTAssertTrue(
            state.handle(
                .streamFailed(.ecg, generation: 2, message: "retry")
            )
        )
        XCTAssertFalse(state.isReady)
        XCTAssertTrue(state.handle(.streamReady(.ecg, generation: 2)))
        XCTAssertTrue(state.isReady)

        state.requestDisconnect()
        XCTAssertFalse(state.handle(.connected(generation: 3)))
        XCTAssertFalse(state.handle(.streamReady(.hr, generation: 3)))
        XCTAssertEqual(state.phase, .idle)
        XCTAssertFalse(state.wantsConnection)
    }

    func test_interruptionNotifications_haveStableStagedEscalation() throws {
        let sessionID = UUID()
        let requests = RecordingInterruptionNotifier.makeRequests(
            sessionID: sessionID,
            reason: "Polar disconnected"
        )

        XCTAssertEqual(
            requests.map(\.identifier),
            [
                RecordingInterruptionNotifier.reconnectingIdentifier,
                RecordingInterruptionNotifier.attentionIdentifier,
            ]
        )
        let reconnectingTrigger = try XCTUnwrap(
            requests[0].trigger as? UNTimeIntervalNotificationTrigger
        )
        let attentionTrigger = try XCTUnwrap(
            requests[1].trigger as? UNTimeIntervalNotificationTrigger
        )
        XCTAssertEqual(
            reconnectingTrigger.timeInterval,
            RecordingInterruptionNotifier.reconnectingDelay
        )
        XCTAssertEqual(
            attentionTrigger.timeInterval,
            RecordingInterruptionNotifier.attentionDelay
        )
        XCTAssertNil(requests[0].content.sound)
        XCTAssertNotNil(requests[1].content.sound)
        XCTAssertEqual(requests[0].content.interruptionLevel, .active)
        XCTAssertEqual(
            requests[1].content.interruptionLevel,
            RecordingNotificationPolicy.attentionInterruptionLevel
        )

        let alreadyStale = RecordingInterruptionNotifier.makeRequests(
            sessionID: sessionID,
            reason: "ECG stale",
            elapsed: 12
        )
        XCTAssertNil(alreadyStale[0].trigger)
        let remainingAttentionTrigger = try XCTUnwrap(
            alreadyStale[1].trigger as? UNTimeIntervalNotificationTrigger
        )
        XCTAssertEqual(remainingAttentionTrigger.timeInterval, 48)

        let attentionAlreadyDue = RecordingInterruptionNotifier.makeRequests(
            sessionID: sessionID,
            reason: "ACC stale",
            elapsed: 61
        )
        XCTAssertNil(attentionAlreadyDue[0].trigger)
        XCTAssertNil(attentionAlreadyDue[1].trigger)
    }

    func test_recordingHealth_requiresActualSamples() {
        let timestamp = Date()
        let emptyRR = SensorEvent(
            timestamp: timestamp,
            data: .hrSamples(
                HRSamples(
                    samples: [
                        HRSample(
                            value: 60,
                            contactSupported: true,
                            contactDetected: false,
                            energyExpended: nil,
                            rrIntervals: []
                        )
                    ]
                )
            )
        )
        let actualRR = SensorEvent(
            timestamp: timestamp,
            data: .hrSamples(
                HRSamples(
                    samples: [
                        HRSample(
                            value: 60,
                            contactSupported: true,
                            contactDetected: true,
                            energyExpended: nil,
                            rrIntervals: [1.0]
                        )
                    ]
                )
            )
        )
        let emptyECG = SensorEvent(
            timestamp: timestamp,
            data: .ecgSamples(ECGSamples(samples: []))
        )
        let emptyACC = SensorEvent(
            timestamp: timestamp,
            data: .accSamples(AccSamples(samples: []))
        )

        XCTAssertNil(emptyRR.recordingHealthStream)
        XCTAssertEqual(actualRR.recordingHealthStream, .hr)
        XCTAssertNil(emptyECG.recordingHealthStream)
        XCTAssertNil(emptyACC.recordingHealthStream)
    }

    func test_interruptionTiming_includesSilenceBeforeDetection() {
        let detectedAt = Date(timeIntervalSince1970: 100)
        let missingSince = RecordingInterruptionTiming.estimatedStart(
            detectedAt: detectedAt,
            alreadyMissingFor: 15
        )

        XCTAssertEqual(missingSince, Date(timeIntervalSince1970: 85))
        XCTAssertEqual(
            RecordingInterruptionTiming.durationMilliseconds(
                from: missingSince,
                to: Date(timeIntervalSince1970: 102)
            ),
            17_000
        )
    }

    func test_interruptionNotificationSchedulingFailure_isSurfaced() async {
        let center = FailingRecordingNotificationCenter()
        let notifier = RecordingInterruptionNotifier(center: center)
        let failureReported = expectation(description: "notification failure surfaced")

        notifier.begin(sessionID: UUID(), reason: "test") { message in
            XCTAssertTrue(message.contains("ContinuousRecording.Reconnecting"))
            XCTAssertTrue(message.contains("ContinuousRecording.ConnectionAttention"))
            failureReported.fulfill()
        }

        await fulfillment(of: [failureReported], timeout: 2)
        XCTAssertEqual(
            center.attemptedIdentifiers,
            [
                RecordingInterruptionNotifier.reconnectingIdentifier,
                RecordingInterruptionNotifier.attentionIdentifier,
            ]
        )
    }

    func test_interruptionNotifications_duplicateBeginSchedulesOnceAndResolveCancels() async {
        let center = RecordingNotificationCenterSpy()
        let notifier = RecordingInterruptionNotifier(center: center)
        let scheduled = expectation(description: "both escalation alerts scheduled")
        scheduled.expectedFulfillmentCount = 2
        center.onAdd = { _ in scheduled.fulfill() }

        let sessionID = UUID()
        notifier.begin(sessionID: sessionID, reason: "test")
        notifier.begin(sessionID: sessionID, reason: "duplicate callback")
        await fulfillment(of: [scheduled], timeout: 2)

        let cancelled = expectation(description: "pending and delivered alerts cancelled")
        cancelled.expectedFulfillmentCount = 2
        center.onRemove = { cancelled.fulfill() }
        notifier.resolve(sessionID: sessionID)
        await fulfillment(of: [cancelled], timeout: 2)

        XCTAssertEqual(
            center.attemptedIdentifiers,
            [
                RecordingInterruptionNotifier.reconnectingIdentifier,
                RecordingInterruptionNotifier.attentionIdentifier,
            ]
        )
        XCTAssertEqual(
            center.pendingRemovalIdentifiers,
            [
                RecordingInterruptionNotifier.reconnectingIdentifier,
                RecordingInterruptionNotifier.attentionIdentifier,
            ]
        )
        XCTAssertEqual(
            center.deliveredRemovalIdentifiers,
            [
                RecordingInterruptionNotifier.reconnectingIdentifier,
                RecordingInterruptionNotifier.attentionIdentifier,
            ]
        )
    }

    func test_watchdogNotificationSchedulingFailure_isSurfaced() async {
        let center = FailingRecordingNotificationCenter()
        let watchdog = RecordingWatchdog(center: center)
        let sessionID = UUID()
        let failureReported = expectation(description: "watchdog failure surfaced")

        watchdog.start(sessionID: sessionID, startedAt: Date()) { message in
            guard message.contains(RecordingWatchdog.notificationIdentifier) else {
                return
            }
            XCTAssertTrue(message.contains("Deliberate test failure"))
            failureReported.fulfill()
        }

        await fulfillment(of: [failureReported], timeout: 2)
        watchdog.stop(sessionID: sessionID, clearJournal: true)
        XCTAssertEqual(
            center.attemptedIdentifiers,
            [RecordingWatchdog.notificationIdentifier]
        )
    }

    func test_uploadBatchState_opensAfterTwoConsecutiveFailures() {
        let state = UploadBatchState(consecutiveFailureLimit: 2)

        XCTAssertFalse(state.recordFailure("first.bin: offline"))
        XCTAssertTrue(state.recordFailure("second.bin: offline"))

        XCTAssertTrue(state.isCircuitOpen)
        XCTAssertEqual(state.failedCount, 2)
        XCTAssertEqual(state.firstError, "first.bin: offline")
    }

    func test_uploadBatchState_successResetsFailureStreakAndDeferralDoesNotConsumeBudget() {
        let state = UploadBatchState(consecutiveFailureLimit: 2)

        XCTAssertFalse(state.recordFailure("first failure"))
        state.recordDeferred("cloud file unavailable")
        state.recordSuccess()
        XCTAssertFalse(state.recordFailure("later failure"))

        XCTAssertFalse(state.isCircuitOpen)
        XCTAssertEqual(state.consecutiveFailureCount, 1)
        XCTAssertEqual(state.succeededCount, 1)
        XCTAssertEqual(state.failedCount, 2)
        XCTAssertEqual(state.deferredCount, 1)
        XCTAssertEqual(state.processedCount, 4)
    }

    func test_uploadBatchState_fileFailuresDoNotStarveLaterFiles() {
        let state = UploadBatchState(consecutiveFailureLimit: 2)

        XCTAssertFalse(
            state.recordFailure(
                "corrupt-a.bin",
                consumesOutageBudget: false
            )
        )
        XCTAssertFalse(
            state.recordFailure(
                "corrupt-b.bin",
                consumesOutageBudget: false
            )
        )
        XCTAssertFalse(state.isCircuitOpen)
        XCTAssertEqual(state.failedCount, 2)
        XCTAssertEqual(state.consecutiveFailureCount, 0)

        XCTAssertFalse(state.recordFailure("server unavailable"))
        XCTAssertTrue(state.recordFailure("server still unavailable"))
        XCTAssertTrue(state.isCircuitOpen)
    }

    func test_uploadFailureClassification_separatesFileAndCollectionFailures() {
        XCTAssertEqual(
            DirectoryUploader.uploadFailure(
                for: UploadCoreError.fileReadFailed("bad.bin")
            ).scope,
            .file
        )
        XCTAssertEqual(
            DirectoryUploader.uploadFailure(
                for: BackgroundUploadError.acceptedFinalization("index")
            ).scope,
            .file
        )
        XCTAssertEqual(
            DirectoryUploader.uploadFailure(
                for: BackgroundUploadError.persistence("job store")
            ).scope,
            .collection
        )
        XCTAssertEqual(
            DirectoryUploader.uploadFailure(
                for: UploadCoreError.network("offline")
            ).scope,
            .collection
        )
    }

    func test_httpFailureClassification_doesNotLetRejectedFilesBlockCollection() {
        for statusCode in [400, 409, 413, 415, 422] {
            XCTAssertEqual(
                BackgroundFileUploadManager.failureScope(
                    forHTTPStatusCode: statusCode
                ),
                .file,
                "HTTP \(statusCode)"
            )
        }
        for statusCode in [301, 401, 403, 404, 408, 429, 500, 503] {
            XCTAssertEqual(
                BackgroundFileUploadManager.failureScope(
                    forHTTPStatusCode: statusCode
                ),
                .collection,
                "HTTP \(statusCode)"
            )
        }
    }

    func test_uploadCollectionRetryStore_persistsCooldownAndBacksOff() throws {
        let suiteName = "UploadCollectionRetryStoreTests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removePersistentDomain(forName: suiteName) }
        let firstStore = UploadCollectionRetryStore(defaults: defaults)
        let startedAt = Date(timeIntervalSince1970: 1_000)

        let first = firstStore.recordCircuitOpen(
            server: "https://example.test/upload",
            sender: "phone",
            now: startedAt
        )
        XCTAssertEqual(first.failureLevel, 1)
        XCTAssertEqual(
            first.nextAttemptAt,
            startedAt.addingTimeInterval(
                UploadCollectionRetryStore.initialDelay
            )
        )

        let relaunchedStore = UploadCollectionRetryStore(defaults: defaults)
        XCTAssertEqual(
            relaunchedStore.nextAttemptAt(
                server: "https://example.test/upload",
                sender: "phone",
                now: startedAt
            ),
            first.nextAttemptAt
        )
        XCTAssertNil(
            relaunchedStore.nextAttemptAt(
                server: "https://other.test/upload",
                sender: "phone",
                now: startedAt
            )
        )

        let second = relaunchedStore.recordCircuitOpen(
            server: "https://example.test/upload",
            sender: "phone",
            now: first.nextAttemptAt
        )
        XCTAssertEqual(second.failureLevel, 2)
        XCTAssertEqual(
            second.nextAttemptAt,
            first.nextAttemptAt.addingTimeInterval(
                UploadCollectionRetryStore.initialDelay * 2
            )
        )

        relaunchedStore.clear(
            server: "https://example.test/upload",
            sender: "phone"
        )
        XCTAssertNil(
            firstStore.nextAttemptAt(
                server: "https://example.test/upload",
                sender: "phone",
                now: startedAt
            )
        )
    }

    func test_uploadInventory_countsEachFileOnceAgainstDoneState() throws {
        let fm = FileManager.default
        let base = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: base, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: base) }

        let fileCount = 500
        let uploadedCount = 125
        var files: [URL] = []
        for index in 0..<fileCount {
            let file = base.appendingPathComponent(String(format: "%05d.bin", index))
            XCTAssertTrue(fm.createFile(atPath: file.path, contents: Data([UInt8(index % 255)])))
            files.append(file)
        }
        for file in files.prefix(uploadedCount) {
            try UploadHelper.markDone(file: file, base: base)
        }
        let doneDirectory = base.appendingPathComponent(".done", isDirectory: true)
        let legacySidecars = try fm.contentsOfDirectory(
            at: doneDirectory,
            includingPropertiesForKeys: nil
        ).filter { $0.pathExtension == "json" }
        XCTAssertTrue(legacySidecars.isEmpty)

        let initial = try UploadHelper.inventory(in: base)
        XCTAssertEqual(initial.totalCount, fileCount)
        XCTAssertEqual(initial.uploadedCount, uploadedCount)
        XCTAssertEqual(initial.pendingCount, fileCount - uploadedCount)

        try Data([1, 2]).write(to: files[0], options: .atomic)
        let afterMutation = try UploadHelper.inventory(in: base)
        XCTAssertEqual(afterMutation.uploadedCount, uploadedCount - 1)
        XCTAssertEqual(afterMutation.pendingCount, fileCount - uploadedCount + 1)
    }

    func test_uploadInventory_cancelledFailsExplicitly() throws {
        let fm = FileManager.default
        let base = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: base, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: base) }
        let token = UploadCancellationToken()
        token.cancel()

        XCTAssertThrowsError(
            try UploadHelper.inventory(in: base, cancellationToken: token)
        ) { error in
            guard case UploadCoreError.cancelled = error else {
                return XCTFail("Unexpected error: \(error)")
            }
        }
    }

    func test_uploadCompletionIndex_migratesAndRemovesVerifiedLegacySidecars() throws {
        let fm = FileManager.default
        let base = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let doneDirectory = base.appendingPathComponent(".done", isDirectory: true)
        try fm.createDirectory(at: doneDirectory, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: base) }

        let files = try (0..<3).map { index -> URL in
            let file = base.appendingPathComponent("legacy-\(index).bin")
            try Data([UInt8(index), 42]).write(to: file, options: .atomic)
            return file
        }
        let originalBytes = try files.map { try Data(contentsOf: $0) }
        let sidecars = try files.map { file -> URL in
            let values = try file.resourceValues(
                forKeys: [.fileSizeKey, .contentModificationDateKey]
            )
            let record = UploadDoneRecord(
                fileName: file.lastPathComponent,
                fileSize: Int64(try XCTUnwrap(values.fileSize)),
                lastModifiedAt: try XCTUnwrap(values.contentModificationDate)
            )
            let sidecar = doneDirectory.appendingPathComponent(
                "\(file.lastPathComponent).json"
            )
            try JSONEncoder().encode(record).write(to: sidecar, options: .atomic)
            return sidecar
        }

        let inventory = try UploadHelper.inventory(in: base)

        XCTAssertEqual(inventory.totalCount, files.count)
        XCTAssertEqual(inventory.uploadedCount, files.count)
        XCTAssertEqual(inventory.pendingCount, 0)
        XCTAssertTrue(
            fm.fileExists(atPath: UploadCompletionIndex.indexURL(in: base).path)
        )
        for sidecar in sidecars {
            XCTAssertFalse(fm.fileExists(atPath: sidecar.path))
        }
        for (index, file) in files.enumerated() {
            XCTAssertEqual(try Data(contentsOf: file), originalBytes[index])
        }

        let reopenedInventory = try UploadHelper.inventory(in: base)
        XCTAssertEqual(reopenedInventory.uploadedCount, files.count)
    }

    func test_uploadCompletionIndex_invalidLegacyRecordFailsWithoutDeletingSources() throws {
        let fm = FileManager.default
        let base = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let doneDirectory = base.appendingPathComponent(".done", isDirectory: true)
        try fm.createDirectory(at: doneDirectory, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: base) }

        let recording = base.appendingPathComponent("recording.bin")
        let recordingBytes = Data([1, 2, 3, 4])
        try recordingBytes.write(to: recording, options: .atomic)
        let invalidSidecar = doneDirectory.appendingPathComponent(
            "z-invalid.bin.json"
        )
        try Data("not-json".utf8).write(to: invalidSidecar, options: .atomic)
        let recordingValues = try recording.resourceValues(
            forKeys: [.fileSizeKey, .contentModificationDateKey]
        )
        let validRecord = UploadDoneRecord(
            fileName: recording.lastPathComponent,
            fileSize: Int64(try XCTUnwrap(recordingValues.fileSize)),
            lastModifiedAt: try XCTUnwrap(recordingValues.contentModificationDate)
        )
        let validSidecar = doneDirectory.appendingPathComponent(
            "\(recording.lastPathComponent).json"
        )
        try JSONEncoder().encode(validRecord).write(
            to: validSidecar,
            options: .atomic
        )

        XCTAssertThrowsError(try UploadHelper.inventory(in: base)) { error in
            guard case UploadCoreError.completionState(let message) = error else {
                return XCTFail("Unexpected error: \(error)")
            }
            XCTAssertTrue(message.contains("z-invalid.bin.json"))
            XCTAssertTrue(message.contains("Decode"))
        }
        XCTAssertTrue(fm.fileExists(atPath: invalidSidecar.path))
        XCTAssertTrue(fm.fileExists(atPath: validSidecar.path))
        XCTAssertEqual(try Data(contentsOf: recording), recordingBytes)

        XCTAssertEqual(try UploadHelper.resetCompletionState(in: base), 2)
        let recoveredInventory = try UploadHelper.inventory(in: base)
        XCTAssertEqual(recoveredInventory.uploadedCount, 0)
        XCTAssertEqual(recoveredInventory.pendingCount, 1)
        XCTAssertFalse(fm.fileExists(atPath: invalidSidecar.path))
        XCTAssertFalse(fm.fileExists(atPath: validSidecar.path))
    }

    func test_uploadCompletionIndex_resetMakesFilesPendingWithoutDeletingRecordings() throws {
        let fm = FileManager.default
        let base = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: base, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: base) }

        let files = try (0..<2).map { index -> URL in
            let file = base.appendingPathComponent("reset-\(index).bin")
            try Data([UInt8(index)]).write(to: file, options: .atomic)
            try UploadHelper.markDone(file: file, base: base)
            return file
        }
        XCTAssertEqual(try UploadHelper.inventory(in: base).uploadedCount, 2)

        XCTAssertEqual(try UploadHelper.resetCompletionState(in: base), 2)

        let resetInventory = try UploadHelper.inventory(in: base)
        XCTAssertEqual(resetInventory.uploadedCount, 0)
        XCTAssertEqual(resetInventory.pendingCount, 2)
        XCTAssertTrue(
            fm.fileExists(atPath: UploadCompletionIndex.indexURL(in: base).path)
        )
        for file in files {
            XCTAssertTrue(fm.fileExists(atPath: file.path))
        }
    }

    func test_uploadCompletionIndex_interruptedResetResumesBeforeMigration() throws {
        let fm = FileManager.default
        let base = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: base, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: base) }

        let indexedFile = base.appendingPathComponent("indexed.bin")
        let legacyFile = base.appendingPathComponent("legacy.bin")
        try Data([1]).write(to: indexedFile)
        try Data([2]).write(to: legacyFile)
        try UploadHelper.markDone(file: indexedFile, base: base)

        let legacyValues = try legacyFile.resourceValues(
            forKeys: [.fileSizeKey, .contentModificationDateKey]
        )
        let legacyRecord = UploadDoneRecord(
            fileName: legacyFile.lastPathComponent,
            fileSize: Int64(try XCTUnwrap(legacyValues.fileSize)),
            lastModifiedAt: try XCTUnwrap(legacyValues.contentModificationDate)
        )
        let doneDirectory = base.appendingPathComponent(".done", isDirectory: true)
        let sidecar = doneDirectory.appendingPathComponent("legacy.bin.json")
        try JSONEncoder().encode(legacyRecord).write(to: sidecar)
        let resetMarker = doneDirectory.appendingPathComponent("reset-in-progress")
        try Data().write(to: resetMarker)

        let inventory = try UploadHelper.inventory(in: base)

        XCTAssertEqual(inventory.uploadedCount, 0)
        XCTAssertEqual(inventory.pendingCount, 2)
        XCTAssertFalse(fm.fileExists(atPath: sidecar.path))
        XCTAssertFalse(fm.fileExists(atPath: resetMarker.path))
    }

    func test_uploadCoordinator_activeMatchingJobsScheduleOneSerializedRerun() {
        let coordinator = UploadSingleFlightCoordinator()
        let allCompletions = expectation(description: "all callers completed")
        allCompletions.expectedFulfillmentCount = 4
        let stateLock = NSLock()
        var operationStarts = 0
        var runningOperations = 0
        var maximumConcurrentOperations = 0

        func operation() -> UploadSingleFlightCoordinator.Operation {
            { finish in
                stateLock.lock()
                operationStarts += 1
                runningOperations += 1
                maximumConcurrentOperations = max(
                    maximumConcurrentOperations,
                    runningOperations
                )
                stateLock.unlock()

                DispatchQueue.global(qos: .utility).asyncAfter(
                    deadline: .now() + 0.05
                ) {
                    stateLock.lock()
                    runningOperations -= 1
                    stateLock.unlock()
                    finish(nil)
                }
            }
        }

        coordinator.submit(
            key: "same",
            operation: operation()
        ) { _ in allCompletions.fulfill() }
        coordinator.submit(
            key: "same",
            operation: operation()
        ) { _ in allCompletions.fulfill() }
        coordinator.submit(
            key: "same",
            operation: operation()
        ) { _ in allCompletions.fulfill() }
        coordinator.submit(
            key: "same",
            operation: operation()
        ) { _ in allCompletions.fulfill() }

        wait(for: [allCompletions], timeout: 2)
        stateLock.lock()
        let finalStarts = operationStarts
        let finalMaximum = maximumConcurrentOperations
        stateLock.unlock()
        XCTAssertEqual(finalStarts, 2)
        XCTAssertEqual(finalMaximum, 1)
    }

    func test_uploadCoordinator_foregroundPreemptsCancellableBackgroundJob() {
        let coordinator = UploadSingleFlightCoordinator()
        let backgroundStarted = expectation(description: "background started")
        let backgroundCancelled = expectation(description: "background cancelled")
        let foregroundStarted = expectation(description: "foreground started")
        let allCompletions = expectation(description: "both callers completed")
        allCompletions.expectedFulfillmentCount = 2
        let stateLock = NSLock()
        var finishBackground: UploadSingleFlightCoordinator.Completion?

        coordinator.submit(
            key: "background",
            priority: .background,
            cancel: { backgroundCancelled.fulfill() },
            operation: { finish in
                stateLock.lock()
                finishBackground = finish
                stateLock.unlock()
                backgroundStarted.fulfill()
            }
        ) { _ in allCompletions.fulfill() }
        wait(for: [backgroundStarted], timeout: 1)

        coordinator.submit(
            key: "foreground",
            priority: .foreground,
            operation: { finish in
                foregroundStarted.fulfill()
                finish(nil)
            }
        ) { _ in allCompletions.fulfill() }

        wait(for: [backgroundCancelled], timeout: 1)
        stateLock.lock()
        let finish = finishBackground
        stateLock.unlock()
        finish?("Upload cancelled")

        wait(for: [foregroundStarted, allCompletions], timeout: 2)
    }

    func test_uploadCoordinator_skipsCancelledPendingJob() {
        let coordinator = UploadSingleFlightCoordinator()
        let completionCalled = expectation(description: "completion called")
        let token = UploadCancellationToken()
        token.cancel()

        coordinator.submit(
            key: "cancelled",
            shouldRun: { !token.isCancelled },
            operation: { _ in
                XCTFail("Cancelled operation must not start")
            }
        ) { status in
            XCTAssertEqual(status, "Upload cancelled")
            completionCalled.fulfill()
        }

        wait(for: [completionCalled], timeout: 1)
    }

    func test_uploadInventoryRefresh_coalescesAndCachesScans() {
        let scanStarted = expectation(description: "scan started")
        let coalescedCompletions = expectation(
            description: "coalesced refresh completions"
        )
        coalescedCompletions.expectedFulfillmentCount = 2
        let releaseScan = DispatchSemaphore(value: 0)
        let stateLock = NSLock()
        var scanCount = 0
        let expected = UploadDirectorySummary(
            totalCount: 50_000,
            pendingCount: 20,
            uploadedCount: 49_980
        )
        let coordinator = UploadInventoryRefreshCoordinator { _ in
            stateLock.lock()
            scanCount += 1
            stateLock.unlock()
            scanStarted.fulfill()
            releaseScan.wait()
            return .success(expected)
        }
        let directory = UploadDirectory(
            id: UUID(),
            name: "Test",
            bookmark: Data()
        )

        coordinator.refresh(directory: directory) { result in
            XCTAssertEqual(try? result.get(), expected)
            coalescedCompletions.fulfill()
        }
        coordinator.refresh(directory: directory) { result in
            XCTAssertEqual(try? result.get(), expected)
            coalescedCompletions.fulfill()
        }
        wait(for: [scanStarted], timeout: 1)
        releaseScan.signal()
        wait(for: [coalescedCompletions], timeout: 2)

        let cachedCompletion = expectation(description: "cached completion")
        coordinator.refresh(directory: directory) { result in
            XCTAssertEqual(try? result.get(), expected)
            cachedCompletion.fulfill()
        }
        wait(for: [cachedCompletion], timeout: 1)

        stateLock.lock()
        let finalScanCount = scanCount
        stateLock.unlock()
        XCTAssertEqual(finalScanCount, 1)
    }

    func test_uploadInventoryRefresh_forceDuringScanRunsFreshFollowUp() {
        let firstScanStarted = expectation(description: "first scan started")
        let firstCompletion = expectation(description: "first completion")
        let forcedCompletion = expectation(description: "forced completion")
        let releaseFirstScan = DispatchSemaphore(value: 0)
        let stateLock = NSLock()
        var scanCount = 0
        let oldSummary = UploadDirectorySummary(
            totalCount: 1,
            pendingCount: 1,
            uploadedCount: 0
        )
        let freshSummary = UploadDirectorySummary(
            totalCount: 2,
            pendingCount: 0,
            uploadedCount: 2
        )
        let coordinator = UploadInventoryRefreshCoordinator { _ in
            stateLock.lock()
            scanCount += 1
            let currentScan = scanCount
            stateLock.unlock()
            if currentScan == 1 {
                firstScanStarted.fulfill()
                releaseFirstScan.wait()
                return .success(oldSummary)
            }
            return .success(freshSummary)
        }
        let directory = UploadDirectory(
            id: UUID(),
            name: "Test",
            bookmark: Data()
        )

        coordinator.refresh(directory: directory) { result in
            XCTAssertEqual(try? result.get(), oldSummary)
            firstCompletion.fulfill()
        }
        wait(for: [firstScanStarted], timeout: 1)
        coordinator.refresh(directory: directory, force: true) { result in
            XCTAssertEqual(try? result.get(), freshSummary)
            forcedCompletion.fulfill()
        }
        releaseFirstScan.signal()

        wait(for: [firstCompletion, forcedCompletion], timeout: 2)
        stateLock.lock()
        let finalScanCount = scanCount
        stateLock.unlock()
        XCTAssertEqual(finalScanCount, 2)
    }

    func test_uploadSummaryCache_roundTripsByDirectory() throws {
        let suiteName = "UploadSummaryCacheTests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removePersistentDomain(forName: suiteName) }
        let directoryID = UUID()
        let summary = UploadDirectorySummary(
            totalCount: 50_000,
            pendingCount: 123,
            uploadedCount: 49_877
        )

        UploadSummaryCache.store(
            summary,
            directoryID: directoryID,
            defaults: defaults
        )
        XCTAssertEqual(
            UploadSummaryCache.load(
                directoryID: directoryID,
                defaults: defaults
            ),
            summary
        )

        UploadSummaryCache.remove(
            directoryID: directoryID,
            defaults: defaults
        )
        XCTAssertNil(
            UploadSummaryCache.load(
                directoryID: directoryID,
                defaults: defaults
            )
        )
    }

    func test_immediateUploadQueue_survivesRelaunchAndPreservesIdentity() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let documents = root.appendingPathComponent("Documents", isDirectory: true)
        let continuous = documents.appendingPathComponent(
            "continuous",
            isDirectory: true
        )
        let databaseURL = root.appendingPathComponent(
            ImmediateUploadQueue.databaseFileName
        )
        try fm.createDirectory(at: continuous, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let file = continuous.appendingPathComponent("123.bin")
        let bytes = Data([1, 2, 3, 4])
        try bytes.write(to: file, options: .atomic)
        let enqueuedAt = Date(timeIntervalSinceReferenceDate: 1_000)
        let original: PendingImmediateUpload
        do {
            let queue = try ImmediateUploadQueue(
                documentsURL: documents,
                databaseURL: databaseURL
            )
            original = try queue.enqueue(fileURL: file, now: enqueuedAt)
        }

        let reopened = try ImmediateUploadQueue(
            documentsURL: documents,
            databaseURL: databaseURL
        )
        XCTAssertEqual(try reopened.allRecords(), [original])
        XCTAssertEqual(original.relativePath, "continuous/123.bin")
        XCTAssertEqual(original.record.fileName, "123.bin")
        XCTAssertEqual(original.record.fileSize, Int64(bytes.count))
        XCTAssertEqual(original.enqueuedAt, enqueuedAt)
        XCTAssertEqual(try reopened.fileURL(for: original), file)
    }

    func test_immediateUploadQueue_failureBacksOffWithoutLosingRecord() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let documents = root.appendingPathComponent("Documents", isDirectory: true)
        let continuous = documents.appendingPathComponent(
            "continuous",
            isDirectory: true
        )
        try fm.createDirectory(at: continuous, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let file = continuous.appendingPathComponent("retry.bin")
        try Data([1]).write(to: file, options: .atomic)
        let queue = try ImmediateUploadQueue(
            documentsURL: documents,
            databaseURL: root.appendingPathComponent("queue.sqlite3")
        )
        let start = Date(timeIntervalSinceReferenceDate: 2_000)
        let pending = try queue.enqueue(fileURL: file, now: start)
        let failed = try queue.markFailed(
            relativePath: pending.relativePath,
            error: "offline",
            now: start
        )

        XCTAssertEqual(failed.attemptCount, 1)
        XCTAssertEqual(failed.lastError, "offline")
        XCTAssertEqual(failed.nextAttemptAt, start.addingTimeInterval(60))
        XCTAssertNil(try queue.nextDue(at: start.addingTimeInterval(59)))
        XCTAssertEqual(
            try queue.nextDue(at: start.addingTimeInterval(60)),
            failed
        )

        let requeued = try queue.enqueue(
            fileURL: file,
            now: start.addingTimeInterval(10)
        )
        XCTAssertEqual(requeued, failed)
        try queue.remove(relativePath: pending.relativePath)
        XCTAssertTrue(try queue.allRecords().isEmpty)
        XCTAssertEqual(try Data(contentsOf: file), Data([1]))
    }

    func test_immediateUploadQueue_replacementResetsFailureState() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let documents = root.appendingPathComponent("Documents", isDirectory: true)
        let continuous = documents.appendingPathComponent(
            "continuous",
            isDirectory: true
        )
        try fm.createDirectory(at: continuous, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let file = continuous.appendingPathComponent("replacement.bin")
        try Data([1]).write(to: file, options: .atomic)
        let queue = try ImmediateUploadQueue(
            documentsURL: documents,
            databaseURL: root.appendingPathComponent("queue.sqlite3")
        )
        let initial = try queue.enqueue(fileURL: file)
        _ = try queue.markFailed(
            relativePath: initial.relativePath,
            error: "offline"
        )

        try Data([2, 3]).write(to: file, options: .atomic)
        let replacement = try queue.enqueue(fileURL: file)

        XCTAssertEqual(replacement.record.fileSize, 2)
        XCTAssertEqual(replacement.attemptCount, 0)
        XCTAssertNil(replacement.nextAttemptAt)
        XCTAssertNil(replacement.lastError)
    }

    func test_immediateUploadQueue_freshRecordingIsNotStarvedByDueRetry() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let documents = root.appendingPathComponent("Documents", isDirectory: true)
        let continuous = documents.appendingPathComponent(
            "continuous",
            isDirectory: true
        )
        try fm.createDirectory(at: continuous, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let queue = try ImmediateUploadQueue(
            documentsURL: documents,
            databaseURL: root.appendingPathComponent("queue.sqlite3")
        )
        let start = Date(timeIntervalSinceReferenceDate: 4_000)
        let olderFile = continuous.appendingPathComponent("older.bin")
        try Data([1]).write(to: olderFile, options: .atomic)
        let older = try queue.enqueue(fileURL: olderFile, now: start)
        _ = try queue.markFailed(
            relativePath: older.relativePath,
            error: "permanent local error",
            now: start
        )

        let newerFile = continuous.appendingPathComponent("newer.bin")
        try Data([2]).write(to: newerFile, options: .atomic)
        let newer = try queue.enqueue(
            fileURL: newerFile,
            now: start.addingTimeInterval(120)
        )

        XCTAssertEqual(
            try queue.nextDue(at: start.addingTimeInterval(120)),
            newer
        )
    }

    func test_immediateUploadQueue_rejectsFilesOutsideDocuments() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let documents = root.appendingPathComponent("Documents", isDirectory: true)
        try fm.createDirectory(at: documents, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }
        let outside = root.appendingPathComponent("outside.bin")
        try Data([1]).write(to: outside)
        let queue = try ImmediateUploadQueue(
            documentsURL: documents,
            databaseURL: root.appendingPathComponent("queue.sqlite3")
        )

        XCTAssertThrowsError(try queue.enqueue(fileURL: outside)) { error in
            XCTAssertTrue(error.localizedDescription.contains("outside"))
        }
        XCTAssertTrue(try queue.allRecords().isEmpty)
    }

    func test_immediateUploadQueue_corruptDatabaseFailsExplicitly() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let documents = root.appendingPathComponent("Documents", isDirectory: true)
        try fm.createDirectory(at: documents, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }
        let databaseURL = root.appendingPathComponent("queue.sqlite3")
        try Data("not-sqlite".utf8).write(to: databaseURL)

        XCTAssertThrowsError(
            try ImmediateUploadQueue(
                documentsURL: documents,
                databaseURL: databaseURL
            )
        ) { error in
            XCTAssertTrue(
                error.localizedDescription.contains("Immediate-upload queue")
            )
        }
        XCTAssertEqual(
            try Data(contentsOf: databaseURL),
            Data("not-sqlite".utf8)
        )
    }

    func test_uploadStableSnapshot_detectsAtomicReplacement() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }
        let file = root.appendingPathComponent("stable.bin")
        try Data([1, 2, 3]).write(to: file, options: .atomic)
        let snapshot = try UploadHelper.readStableFile(file)

        try Data([4, 5, 6]).write(to: file, options: .atomic)

        XCTAssertThrowsError(
            try UploadHelper.verifyUnchanged(snapshot, fileURL: file)
        ) { error in
            XCTAssertTrue(error.localizedDescription.contains("changed"))
        }
    }

    func test_uploadCompletionIndex_pointLookupUsesCapturedRecord() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }
        let record = UploadDoneRecord(
            fileName: "captured.bin",
            fileSize: 42,
            lastModifiedAt: Date(timeIntervalSinceReferenceDate: 3_000)
        )

        try UploadHelper.markDone(record: record, base: root)

        XCTAssertEqual(
            try UploadHelper.doneRecord(fileName: record.fileName, base: root),
            record
        )
        XCTAssertNil(
            try UploadHelper.doneRecord(fileName: "missing.bin", base: root)
        )
    }

    func test_uploadFileCoordinator_prioritizesImmediateAndCoalescesFile() {
        let coordinator = UploadFileCoordinator()
        let activeStarted = expectation(description: "active transfer started")
        let completions = expectation(description: "all transfers completed")
        completions.expectedFulfillmentCount = 4
        let releaseActive = DispatchSemaphore(value: 0)
        let lock = NSLock()
        var order: [String] = []
        var duplicateOperationCount = 0

        coordinator.submit(
            key: "active",
            priority: .background,
            operation: { finish in
                lock.lock()
                order.append("active")
                lock.unlock()
                activeStarted.fulfill()
                releaseActive.wait()
                finish(nil)
            }
        ) { _ in completions.fulfill() }
        wait(for: [activeStarted], timeout: 1)

        coordinator.submit(
            key: "backlog",
            priority: .background,
            operation: { finish in
                lock.lock()
                order.append("backlog")
                lock.unlock()
                finish(nil)
            }
        ) { _ in completions.fulfill() }
        coordinator.submit(
            key: "new-recording",
            priority: .immediate,
            operation: { finish in
                lock.lock()
                order.append("immediate")
                duplicateOperationCount += 1
                lock.unlock()
                finish(nil)
            }
        ) { _ in completions.fulfill() }
        coordinator.submit(
            key: "new-recording",
            priority: .immediate,
            operation: { finish in
                lock.lock()
                duplicateOperationCount += 1
                lock.unlock()
                finish(nil)
            }
        ) { _ in completions.fulfill() }

        DispatchQueue.global(qos: .utility).asyncAfter(
            deadline: .now() + 0.05
        ) {
            releaseActive.signal()
        }
        wait(for: [completions], timeout: 2)

        lock.lock()
        let finalOrder = order
        let finalDuplicateCount = duplicateOperationCount
        lock.unlock()
        XCTAssertEqual(finalOrder, ["active", "immediate", "backlog"])
        XCTAssertEqual(finalDuplicateCount, 1)
    }

    func test_sensorBagBackfillIndex_migratesVerifiedLegacyJSON() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let expected = [
            "continuous/100.bin": SensorBagBackfillRecord(
                fileSize: 123,
                lastModifiedAt: Date(timeIntervalSinceReferenceDate: 456),
                completedAt: Date(timeIntervalSinceReferenceDate: 789)
            ),
            "orthostatic/200.bin": SensorBagBackfillRecord(
                fileSize: 321,
                lastModifiedAt: Date(timeIntervalSinceReferenceDate: 654),
                completedAt: Date(timeIntervalSinceReferenceDate: 987)
            ),
        ]
        let legacyURL = SensorBagBackfillIndex.legacyURL(in: root)
        try JSONEncoder().encode(expected).write(to: legacyURL, options: .atomic)

        let migrated = try SensorBagBackfillIndex.records(in: root)

        XCTAssertEqual(migrated, expected)
        XCTAssertTrue(
            fm.fileExists(
                atPath: SensorBagBackfillIndex.databaseURL(in: root).path
            )
        )
        XCTAssertFalse(fm.fileExists(atPath: legacyURL.path))
        XCTAssertEqual(try SensorBagBackfillIndex.records(in: root), expected)
    }

    func test_sensorBagBackfillIndex_invalidLegacyJSONFailsWithoutDeletion() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let legacyURL = SensorBagBackfillIndex.legacyURL(in: root)
        let invalidData = Data("not-json".utf8)
        try invalidData.write(to: legacyURL, options: .atomic)

        XCTAssertThrowsError(try SensorBagBackfillIndex.records(in: root)) { error in
            XCTAssertTrue(error.localizedDescription.contains("decode legacy index"))
        }
        XCTAssertEqual(try Data(contentsOf: legacyURL), invalidData)
    }

    func test_sensorBagBackfillIndex_upsertAndResetAreTransactional() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let key = "continuous/recording.bin"
        try SensorBagBackfillIndex.markCompleted(
            key: key,
            fileSize: 10,
            lastModifiedAt: Date(timeIntervalSinceReferenceDate: 20),
            completedAt: Date(timeIntervalSinceReferenceDate: 30),
            in: root
        )
        let replacement = SensorBagBackfillRecord(
            fileSize: 40,
            lastModifiedAt: Date(timeIntervalSinceReferenceDate: 50),
            completedAt: Date(timeIntervalSinceReferenceDate: 60)
        )
        try SensorBagBackfillIndex.markCompleted(
            key: key,
            fileSize: replacement.fileSize,
            lastModifiedAt: replacement.lastModifiedAt,
            completedAt: replacement.completedAt,
            in: root
        )

        XCTAssertEqual(
            try SensorBagBackfillIndex.records(in: root),
            [key: replacement]
        )
        XCTAssertEqual(
            try SensorBagBackfillIndex.reset(in: root),
            SensorBagBackfillResetResult(
                removedRecords: 1,
                warningMessage: nil
            )
        )
        XCTAssertEqual(try SensorBagBackfillIndex.records(in: root), [:])
    }

    func test_sensorBagBackfillIndex_tracksHeartRateMigrationSeparately() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let modified = Date(timeIntervalSince1970: 1_000)
        try SensorBagBackfillIndex.markHeartRateMigrationCompleted(
            key: "continuous/recording.bin",
            fileSize: 42,
            lastModifiedAt: modified,
            in: root
        )
        XCTAssertTrue(try SensorBagBackfillIndex.records(in: root).isEmpty)
        XCTAssertEqual(
            try SensorBagBackfillIndex.heartRateMigrationRecords(in: root)["continuous/recording.bin"]?.fileSize,
            42
        )
        XCTAssertEqual(try SensorBagBackfillIndex.reset(in: root).removedRecords, 1)
        XCTAssertTrue(try SensorBagBackfillIndex.heartRateMigrationRecords(in: root).isEmpty)
    }

    func test_legacyHeartRateMigration_selectsOnlyExactOwnSamples() throws {
        let start = Date(timeIntervalSince1970: 1_000)
        let bundleID = "com.artemz.fitness-exporter-my"
        let firstID = UUID()
        let secondID = UUID()
        func sample(
            _ id: UUID,
            at timestamp: Date,
            bpm: Double,
            source: String = "com.artemz.fitness-exporter-my",
            count: Int = 1,
            metadataEmpty: Bool = true
        ) -> SensorBagPersistence.LegacyHeartRateObservation {
            .init(
                id: id,
                timestamp: timestamp,
                duration: 0,
                bpm: bpm,
                count: count,
                metadataEmpty: metadataEmpty,
                sourceBundleIdentifier: source
            )
        }
        let points = [(start, 70.0), (start.addingTimeInterval(1), 72.0)]
        let own = [
            sample(firstID, at: start, bpm: 70),
            sample(secondID, at: start.addingTimeInterval(1), bpm: 72)
        ]
        let ignored = [
            sample(UUID(), at: start, bpm: 70, count: 2),
            sample(UUID(), at: start, bpm: 70, metadataEmpty: false),
            sample(UUID(), at: start.addingTimeInterval(2), bpm: 70)
        ]
        XCTAssertEqual(
            try SensorBagPersistence.legacyHeartRateSampleIDs(
                points: points,
                observations: own + ignored,
                currentBundleIdentifier: bundleID
            ),
            Set([firstID, secondID])
        )
        XCTAssertThrowsError(try SensorBagPersistence.legacyHeartRateSampleIDs(
            points: points,
            observations: own + [sample(UUID(), at: start, bpm: 70, source: "watch")],
            currentBundleIdentifier: bundleID
        ))
        XCTAssertThrowsError(try SensorBagPersistence.legacyHeartRateSampleIDs(
            points: points,
            observations: [sample(UUID(), at: start, bpm: 70, source: "com.artemz.fitness-exporter")],
            currentBundleIdentifier: bundleID
        ))
        XCTAssertThrowsError(try SensorBagPersistence.legacyHeartRateSampleIDs(
            points: points,
            observations: own + [sample(UUID(), at: start, bpm: 70)],
            currentBundleIdentifier: bundleID
        ))
    }

    func test_heartRateSeriesVerification_requiresExactPointsAcrossSplitSamples() throws {
        let start = Date(timeIntervalSince1970: 1_000)
        let points = [
            (start, 70.0),
            (start.addingTimeInterval(1), 72.0),
            (start.addingTimeInterval(2), 74.0),
            (start.addingTimeInterval(3), 76.0)
        ]
        let firstID = UUID()
        let secondID = UUID()
        let first = SensorBagPersistence.HeartRateSeriesObservation(
            id: firstID, syncIdentifier: nil, points: Array(points.prefix(2))
        )
        let second = SensorBagPersistence.HeartRateSeriesObservation(
            id: secondID, syncIdentifier: nil, points: Array(points.suffix(2))
        )
        XCTAssertEqual(
            try SensorBagPersistence.matchingHeartRateSeriesIDs(
                points: points, observations: [first, second], syncIdentifier: "bag-1"
            ),
            Set([firstID, secondID])
        )
        XCTAssertThrowsError(try SensorBagPersistence.matchingHeartRateSeriesIDs(
            points: points, observations: [first], syncIdentifier: "bag-1"
        ))

        let unrelated = SensorBagPersistence.HeartRateSeriesObservation(
            id: secondID,
            syncIdentifier: nil,
            points: [(start.addingTimeInterval(2), 99.0), (start.addingTimeInterval(3), 76.0)]
        )
        XCTAssertThrowsError(try SensorBagPersistence.matchingHeartRateSeriesIDs(
            points: points, observations: [first, unrelated], syncIdentifier: "bag-1"
        ))

        let synced = [
            SensorBagPersistence.HeartRateSeriesObservation(
                id: firstID, syncIdentifier: "bag-1", points: Array(points.prefix(2))
            ),
            SensorBagPersistence.HeartRateSeriesObservation(
                id: secondID, syncIdentifier: "bag-1", points: Array(points.suffix(2))
            )
        ]
        XCTAssertEqual(try SensorBagPersistence.matchingHeartRateSeriesIDs(
            points: points, observations: synced, syncIdentifier: "bag-1"
        ), Set([firstID, secondID]))
        XCTAssertThrowsError(try SensorBagPersistence.matchingHeartRateSeriesIDs(
            points: points, observations: [synced[0]], syncIdentifier: "bag-1"
        ))
    }

    func test_heartRateNormalization_excludesInvalidAndKeepsLastTimestampValue() {
        let start = Date(timeIntervalSince1970: 1_000)
        let points = [
            (start, 70.0),
            (start.addingTimeInterval(1), 0.0),
            (start, 72.0),
            (start.addingTimeInterval(2), 74.0)
        ]
        let normalized = SensorBagPersistence.normalizedHeartRatePoints(points)
        XCTAssertEqual(normalized.count, 2)
        XCTAssertEqual(normalized.map(\.0), [start, start.addingTimeInterval(2)])
        XCTAssertEqual(normalized.map(\.1), [72, 74])
    }

    func test_legacyHeartRateMigration_includesExcludedZeroInDeletionCandidates() throws {
        let start = Date(timeIntervalSince1970: 1_000)
        let raw = [(start, 0.0), (start.addingTimeInterval(1), 72.0)]
        let replacement = SensorBagPersistence.HeartRateSeriesObservation(
            id: UUID(),
            syncIdentifier: "bag-1",
            points: SensorBagPersistence.normalizedHeartRatePoints(raw)
        )
        XCTAssertEqual(try SensorBagPersistence.matchingHeartRateSeriesIDs(
            points: SensorBagPersistence.normalizedHeartRatePoints(raw),
            observations: [replacement],
            syncIdentifier: "bag-1"
        ), Set([replacement.id]))

        let zeroID = UUID()
        XCTAssertEqual(try SensorBagPersistence.legacyHeartRateSampleIDs(
            points: raw,
            observations: [.init(
                id: zeroID,
                timestamp: start,
                duration: 0,
                bpm: 0,
                count: 1,
                metadataEmpty: true,
                sourceBundleIdentifier: "com.artemz.fitness-exporter-my"
            )],
            currentBundleIdentifier: "com.artemz.fitness-exporter-my"
        ), Set([zeroID]))
    }

    func test_sensorBagBackfillIndex_interruptedResetFinishesBeforeMigration() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        try SensorBagBackfillIndex.markCompleted(
            key: "continuous/indexed.bin",
            fileSize: 1,
            lastModifiedAt: Date(timeIntervalSinceReferenceDate: 2),
            completedAt: Date(timeIntervalSinceReferenceDate: 3),
            in: root
        )
        let legacy = [
            "continuous/legacy.bin": SensorBagBackfillRecord(
                fileSize: 4,
                lastModifiedAt: Date(timeIntervalSinceReferenceDate: 5),
                completedAt: Date(timeIntervalSinceReferenceDate: 6)
            )
        ]
        let legacyURL = SensorBagBackfillIndex.legacyURL(in: root)
        try JSONEncoder().encode(legacy).write(to: legacyURL, options: .atomic)
        let markerURL = SensorBagBackfillIndex.resetMarkerURL(in: root)
        try Data().write(to: markerURL, options: .atomic)

        XCTAssertEqual(try SensorBagBackfillIndex.records(in: root), [:])
        XCTAssertFalse(fm.fileExists(atPath: legacyURL.path))
        XCTAssertFalse(fm.fileExists(atPath: markerURL.path))
    }

    func test_sensorBagBackfillIndex_resetRecoversCorruptSQLiteAndReportsIt() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let databaseURL = SensorBagBackfillIndex.databaseURL(in: root)
        try Data("not-sqlite".utf8).write(to: databaseURL, options: .atomic)

        let result = try SensorBagBackfillIndex.reset(in: root)

        XCTAssertEqual(result.removedRecords, 0)
        XCTAssertTrue(
            try XCTUnwrap(result.warningMessage).contains(
                "Unreadable SQLite state was intentionally cleared"
            )
        )
        XCTAssertEqual(try SensorBagBackfillIndex.records(in: root), [:])
    }

    func test_sensorBagBackfillIndex_resetReportsClearedInvalidLegacyJSON() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }

        let legacyURL = SensorBagBackfillIndex.legacyURL(in: root)
        try Data("not-json".utf8).write(to: legacyURL, options: .atomic)

        let result = try SensorBagBackfillIndex.reset(in: root)

        XCTAssertEqual(result.removedRecords, 0)
        XCTAssertTrue(
            try XCTUnwrap(result.warningMessage).contains(
                "Unreadable legacy JSON was intentionally cleared"
            )
        )
        XCTAssertFalse(fm.fileExists(atPath: legacyURL.path))
        XCTAssertEqual(try SensorBagBackfillIndex.records(in: root), [:])
    }

    func test_backgroundUploadBody_preservesServerContractAndSourceBytes() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        try fm.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? fm.removeItem(at: root) }
        let bytes = Data((0..<10_000).map { UInt8($0 % 251) })
        let sender = "contract-test-sender"
        let sourcePath = "/Documents/continuous/unchanged-name.bin"

        let prepared = try BackgroundUploadBodyBuilder.prepare(
            jobID: UUID().uuidString,
            server: "https://example.test/upload/",
            sender: sender,
            directoryName: "Continuous",
            fileName: "unchanged-name.bin",
            fullPath: sourcePath,
            fileBytes: bytes,
            bodiesDirectoryURL: root
        )

        XCTAssertEqual(
            prepared.request.url?.absoluteString,
            "https://example.test/upload/file"
        )
        XCTAssertEqual(prepared.request.httpMethod, "POST")
        XCTAssertEqual(
            prepared.request.value(forHTTPHeaderField: "Content-Type"),
            "application/x-plist"
        )
        XCTAssertEqual(
            prepared.request.value(forHTTPHeaderField: "Content-Encoding"),
            "gzip"
        )
        XCTAssertNil(prepared.request.httpBody)

        let compressed = try Data(contentsOf: prepared.bodyURL)
        let plistData = try gunzip(compressed)
        let decoded = try XCTUnwrap(
            try PropertyListSerialization.propertyList(
                from: plistData,
                format: nil
            ) as? [String: Any]
        )
        let senderHash = SHA256.hash(
            data: Data((sender + HealthDataExporter.SENDER_EXTRA_KEY).utf8)
        ).map { String(format: "%02x", $0) }.joined()

        XCTAssertEqual(decoded.count, 6)
        XCTAssertEqual(decoded["version"] as? String, HealthDataExporter.VERSION)
        XCTAssertEqual(decoded["sender_sha256"] as? String, senderHash)
        XCTAssertEqual(decoded["dir_name"] as? String, "Continuous")
        XCTAssertEqual(decoded["file_name"] as? String, "unchanged-name.bin")
        XCTAssertEqual(decoded["full_path"] as? String, sourcePath)
        XCTAssertEqual(decoded["file_bytes"] as? Data, bytes)
        XCTAssertFalse(
            fm.fileExists(
                atPath: root.appendingPathComponent(
                    prepared.bodyURL.deletingPathExtension()
                        .lastPathComponent + ".plist.partial"
                ).path
            )
        )
    }

    func test_backgroundUpload_unknownOutcomeCanRetryAndCommitCompletion() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        let base = root.appendingPathComponent("continuous")
        try FileManager.default.createDirectory(at: base, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let file = base.appendingPathComponent("600.bin")
        let bytes = Data("immutable recording".utf8)
        try bytes.write(to: file)
        let snapshot = try UploadHelper.readStableFile(file)
        let bookmark = try base.bookmarkData(options: .minimalBookmark, includingResourceValuesForKeys: nil, relativeTo: nil)
        let store = try BackgroundUploadJobStore(rootURL: root.appendingPathComponent("jobs"))
        let id = UUID().uuidString
        let job = BackgroundUploadJob(
            version: BackgroundUploadJob.schemaVersion, id: id, deduplicationKey: "same-destination",
            state: .unknown, taskIdentifier: 42, bodyFileName: "\(id).body",
            basePath: base.path, baseBookmark: bookmark, sourceFilePath: file.path,
            record: snapshot.record, sourceSystemFileNumber: snapshot.systemFileNumber,
            immediateRelativePath: nil, createdAt: Date(), lastError: "Response lost"
        )
        try store.insert(job)
        try Data("old body".utf8).write(to: store.bodyURL(fileName: job.bodyFileName))
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [SuccessfulUploadProtocol.self]
        let manager = BackgroundFileUploadManager(store: store, configuration: configuration)
        let completed = expectation(description: "uncertain upload is retried")
        try manager.uploadFile(
            deduplicationKey: job.deduplicationKey, server: "https://upload.test/upload/", sender: "test",
            directoryName: "continuous", baseURL: base, baseBookmark: bookmark, sourceFileURL: file,
            fileBytes: snapshot.data, record: snapshot.record, sourceSystemFileNumber: snapshot.systemFileNumber,
            immediateRelativePath: nil, cancellationToken: nil,
            validateSource: { try UploadHelper.verifyUnchanged(snapshot, fileURL: file) }
        ) { failure in
            XCTAssertNil(failure)
            completed.fulfill()
        }
        wait(for: [completed], timeout: 10)
        XCTAssertEqual(try UploadHelper.doneRecord(fileName: file.lastPathComponent, base: base), snapshot.record)
        XCTAssertTrue(try store.allJobs().isEmpty)
        XCTAssertEqual(try Data(contentsOf: file), bytes)
        withExtendedLifetime(manager) {}
    }

    func test_immediateUploadQueue_retryTimeSurvivesReopeningUntilSuccess() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let file = root.appendingPathComponent("600.bin")
        try Data([1, 2, 3]).write(to: file)
        let databaseURL = root.appendingPathComponent("queue.sqlite3")
        let now = Date(timeIntervalSince1970: 100)
        do {
            let queue = try ImmediateUploadQueue(documentsURL: root, databaseURL: databaseURL)
            let pending = try queue.enqueue(fileURL: file, now: now)
            _ = try queue.markFailed(relativePath: pending.relativePath, error: "Response lost", now: now)
        }
        let reopened = try ImmediateUploadQueue(documentsURL: root, databaseURL: databaseURL)
        XCTAssertEqual(try reopened.nextRetryAt(), now.addingTimeInterval(60))
        XCTAssertNil(try reopened.nextDue(at: now.addingTimeInterval(59)))
        let due = try XCTUnwrap(reopened.nextDue(at: now.addingTimeInterval(60)))
        try reopened.remove(relativePath: due.relativePath)
        XCTAssertNil(try reopened.nextRetryAt())
    }

    func test_immediateRetry_overduePersistedDeadlineCannotCauseTightLoop() {
        let now = Date(timeIntervalSince1970: 1_000)
        // A failed SQLite write may leave the previous retry deadline overdue.
        XCTAssertEqual(ImmediateUploadService.retryDelay(until: now.addingTimeInterval(-600), now: now), 60)
        XCTAssertEqual(ImmediateUploadService.retryDelay(until: now.addingTimeInterval(3_600), now: now), 3_600)
    }

    func test_backgroundUploadJobStore_roundTripsDurableStateTransitions() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        defer { try? fm.removeItem(at: root) }
        let store = try BackgroundUploadJobStore(rootURL: root)
        let id = UUID().uuidString
        let record = UploadDoneRecord(
            fileName: "recording.bin",
            fileSize: 123,
            lastModifiedAt: Date(timeIntervalSinceReferenceDate: 456)
        )
        var job = BackgroundUploadJob(
            version: BackgroundUploadJob.schemaVersion,
            id: id,
            deduplicationKey: "destination-and-source",
            state: .staged,
            taskIdentifier: nil,
            bodyFileName: "\(id).body",
            basePath: "/Documents/continuous",
            baseBookmark: Data([1, 2, 3]),
            sourceFilePath: "/Documents/continuous/recording.bin",
            record: record,
            sourceSystemFileNumber: 99,
            immediateRelativePath: "continuous/recording.bin",
            createdAt: Date(timeIntervalSinceReferenceDate: 789),
            lastError: nil
        )

        try store.insert(job)
        XCTAssertEqual(try store.job(id: id), job)
        XCTAssertEqual(
            try store.job(deduplicationKey: job.deduplicationKey),
            job
        )

        job.state = .submitted
        job.taskIdentifier = 42
        try store.update(job)
        XCTAssertEqual(try store.allJobs(), [job])

        job.state = .accepted
        try store.update(job)
        XCTAssertEqual(try store.job(id: id), job)

        try store.remove(id: id)
        XCTAssertNil(try store.job(id: id))
    }

    func test_backgroundUploadJobStore_keepsCorruptStateForDiagnosis() throws {
        let fm = FileManager.default
        let root = fm.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        defer { try? fm.removeItem(at: root) }
        let store = try BackgroundUploadJobStore(rootURL: root)
        let corruptURL = store.jobsDirectoryURL.appendingPathComponent(
            "corrupt.json"
        )
        let corruptData = Data("not-json".utf8)
        try corruptData.write(to: corruptURL)

        XCTAssertThrowsError(try store.allJobs()) { error in
            XCTAssertTrue(
                error.localizedDescription.contains("Background upload state failed")
            )
        }
        XCTAssertEqual(try Data(contentsOf: corruptURL), corruptData)
    }

    func test_incrementalCursorReset_removesOnlyMatchingEntriesAndReportsCount() throws {
        let suiteName = "IncrementalExporterTests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removePersistentDomain(forName: suiteName) }

        let firstCursor = IncrementalExporter.USER_DEFAULTS_KEY_PREFIX + "heart-rate"
        let secondCursor = IncrementalExporter.USER_DEFAULTS_KEY_PREFIX + "steps"
        defaults.set(Date(), forKey: firstCursor)
        defaults.set(Date(), forKey: secondCursor)
        defaults.set("keep", forKey: "unrelated-setting")

        let result = try IncrementalExporter.resetCursors(userDefaults: defaults)

        XCTAssertEqual(result.removedEntries, 2)
        XCTAssertNil(defaults.object(forKey: firstCursor))
        XCTAssertNil(defaults.object(forKey: secondCursor))
        XCTAssertEqual(defaults.string(forKey: "unrelated-setting"), "keep")
    }

    func test_incrementalCursorReset_whenEmpty_reportsZero() throws {
        let suiteName = "IncrementalExporterTests.\(UUID().uuidString)"
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))
        defer { defaults.removePersistentDomain(forName: suiteName) }

        let result = try IncrementalExporter.resetCursors(userDefaults: defaults)

        XCTAssertEqual(result.removedEntries, 0)
    }
}

private func gunzip(_ compressed: Data) throws -> Data {
    var stream = z_stream()
    let status = inflateInit2_(
        &stream,
        MAX_WBITS + 32,
        ZLIB_VERSION,
        Int32(MemoryLayout<z_stream>.size)
    )
    guard status == Z_OK else {
        throw NSError(
            domain: "BackgroundUploadTests",
            code: Int(status),
            userInfo: [NSLocalizedDescriptionKey: "inflate initialization failed"]
        )
    }
    defer { inflateEnd(&stream) }

    return try compressed.withUnsafeBytes { inputBuffer in
        stream.next_in = UnsafeMutablePointer<Bytef>(
            mutating: inputBuffer.bindMemory(to: Bytef.self).baseAddress
        )
        stream.avail_in = uInt(inputBuffer.count)
        var output = Data()
        var result = Int32(Z_OK)
        repeat {
            var chunk = Data(count: 64 * 1_024)
            result = chunk.withUnsafeMutableBytes { outputBuffer in
                stream.next_out = outputBuffer.bindMemory(
                    to: Bytef.self
                ).baseAddress
                stream.avail_out = uInt(outputBuffer.count)
                return inflate(&stream, Z_NO_FLUSH)
            }
            guard result == Z_OK || result == Z_STREAM_END else {
                throw NSError(
                    domain: "BackgroundUploadTests",
                    code: Int(result),
                    userInfo: [NSLocalizedDescriptionKey: "inflate failed"]
                )
            }
            output.append(chunk.prefix(chunk.count - Int(stream.avail_out)))
        } while result != Z_STREAM_END
        return output
    }
}

private final class FailingRecordingNotificationCenter: RecordingNotificationScheduling {
    private(set) var attemptedIdentifiers: [String] = []

    func add(_ request: UNNotificationRequest) async throws {
        attemptedIdentifiers.append(request.identifier)
        throw TestError.failed
    }

    func removePendingNotificationRequests(withIdentifiers identifiers: [String]) {}

    func removeDeliveredNotifications(withIdentifiers identifiers: [String]) {}

    private enum TestError: LocalizedError {
        case failed

        var errorDescription: String? { "Deliberate test failure" }
    }
}

private final class RecordingNotificationCenterSpy: RecordingNotificationScheduling {
    private let lock = NSLock()
    private var addedIdentifiers: [String] = []
    private var pendingRemovals: [String] = []
    private var deliveredRemovals: [String] = []

    var onAdd: ((String) -> Void)?
    var onRemove: (() -> Void)?

    var attemptedIdentifiers: [String] {
        lock.withLock { addedIdentifiers }
    }

    var pendingRemovalIdentifiers: [String] {
        lock.withLock { pendingRemovals }
    }

    var deliveredRemovalIdentifiers: [String] {
        lock.withLock { deliveredRemovals }
    }

    func add(_ request: UNNotificationRequest) async throws {
        lock.withLock {
            addedIdentifiers.append(request.identifier)
        }
        onAdd?(request.identifier)
    }

    func removePendingNotificationRequests(withIdentifiers identifiers: [String]) {
        lock.withLock {
            pendingRemovals.append(contentsOf: identifiers)
        }
        onRemove?()
    }

    func removeDeliveredNotifications(withIdentifiers identifiers: [String]) {
        lock.withLock {
            deliveredRemovals.append(contentsOf: identifiers)
        }
        onRemove?()
    }
}

private final class SuccessfulUploadProtocol: URLProtocol {
    override class func canInit(with request: URLRequest) -> Bool { request.url?.host == "upload.test" }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
    override func startLoading() {
        let response = HTTPURLResponse(url: request.url!, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: nil)!
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
        client?.urlProtocolDidFinishLoading(self)
    }
    override func stopLoading() {}
}
