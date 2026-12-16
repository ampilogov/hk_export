import Combine
import PolarBleSdk
import RxSwift
import XCTest
@testable import fitness_exporter

final class PolarStreamRecoveryTests: XCTestCase {
    func test_streamRecovery_retriesEachSilentStreamBeforeReconnecting() {
        for stream in SensorStreamKind.allCases {
            var connection = BluetoothConnectionStateMachine()
            connection.requestConnection(requiredStreams: [.hr, .ecg, .acc])
            connection.handle(.connected(generation: 1))
            for kind in SensorStreamKind.allCases {
                connection.handle(.streamReady(kind, generation: 1))
            }
            var recovery = RecordingStreamRecovery()
            func check(_ seconds: TimeInterval) -> RecordingStreamRecovery.Action {
                recovery.action(for: [stream], connection: connection, at: Date(timeIntervalSince1970: seconds))
            }

            XCTAssertEqual(check(15), .restart([stream]))
            connection.handle(.streamFailed(stream, generation: 1, message: "silent"))
            XCTAssertEqual(check(20), .none)
            XCTAssertEqual(check(25), .none)
            XCTAssertEqual(check(30), .restart([stream]))
            XCTAssertEqual(check(40), .none)
            XCTAssertEqual(check(45), .reconnect)
        }
    }

    func test_streamRecovery_rearmsOneStreamWhileAnotherKeepsGapOpen() {
        var connection = BluetoothConnectionStateMachine()
        connection.requestConnection(requiredStreams: [.hr, .ecg, .acc])
        connection.handle(.connected(generation: 1))
        var recovery = RecordingStreamRecovery()
        func check(_ seconds: TimeInterval, _ stale: Set<SensorStreamKind>) -> RecordingStreamRecovery.Action {
            recovery.action(for: stale, connection: connection, at: Date(timeIntervalSince1970: seconds))
        }

        XCTAssertEqual(check(15, [.acc, .ecg]), .restart([.acc, .ecg]))
        XCTAssertEqual(check(20, [.ecg]), .none)
        XCTAssertEqual(check(30, [.ecg]), .restart([.ecg]))
        XCTAssertEqual(check(35, [.acc, .ecg]), .restart([.acc]))
        XCTAssertEqual(check(45, [.acc]), .none)
        XCTAssertEqual(check(50, []), .none)
        XCTAssertEqual(check(75, [.acc]), .restart([.acc]))
        recovery.streamReady(.acc)
        XCTAssertEqual(check(110, [.acc]), .restart([.acc]))
    }

    func test_streamRecovery_allowsStartupAndLimitsDisruptiveReconnects() {
        var connection = BluetoothConnectionStateMachine()
        connection.requestConnection(requiredStreams: [.hr, .ecg, .acc])
        connection.handle(.connected(generation: 1))
        var recovery = RecordingStreamRecovery()
        func check(_ seconds: TimeInterval) -> RecordingStreamRecovery.Action {
            recovery.action(for: [.hr], connection: connection, at: Date(timeIntervalSince1970: seconds))
        }

        // No failure callback, as when a subscription hangs.
        XCTAssertEqual(check(15), .restart([.hr]))
        XCTAssertEqual(check(30), .restart([.hr]))
        XCTAssertEqual(check(45), .reconnect)
        connection.handle(.disconnected(generation: 1, pairingError: false))
        XCTAssertEqual(check(50), .none)
        connection.handle(.connected(generation: 2))
        recovery.connected(at: Date(timeIntervalSince1970: 55))
        XCTAssertEqual(check(60), .none)
        XCTAssertEqual(check(65), .restart([.hr]))
        XCTAssertEqual(check(95), .restart([.hr]))
        XCTAssertEqual(check(345), .reconnect)
        connection.requestDisconnect()
        XCTAssertEqual(check(700), .none)
    }

    private final class Sensor {
        let info: PolarDeviceInfo = ("test", UUID(), -50, "Polar H10", true)
        var connects = 0
        var disconnects = 0
        var reconnectTimeouts: [(delay: TimeInterval, work: DispatchWorkItem)] = []
        var starts: [SensorStreamKind: Int] = [:]
        var blockedSettings: PolarDeviceDataType?
        var onHRRestart: (() -> Void)?
        let heartRate = PublishSubject<PolarHrData>()

        func makeBackend() -> PolarSDKBackend {
            PolarSDKBackend(client: PolarStreamingClient(
                connect: { self.connects += 1 },
                disconnect: { self.disconnects += 1 },
                requestSettings: { feature in
                    if self.blockedSettings == feature { return .never() }
                    return .just(PolarSensorSetting([.sampleRate: 130]))
                },
                hr: {
                    self.starts[.hr, default: 0] += 1
                    if self.starts[.hr] == 2 { self.onHRRestart?() }
                    return self.heartRate.asObservable()
                },
                ecg: { _ in
                    self.starts[.ecg, default: 0] += 1
                    return .never()
                },
                acc: { _ in
                    self.starts[.acc, default: 0] += 1
                    return .never()
                }
            ), scheduleReconnectTimeout: { delay, work in
                self.reconnectTimeouts.append((delay, work))
            })
        }

        func announceConnection(to backend: PolarSDKBackend) {
            backend.deviceConnected(info)
            backend.bleSdkFeatureReady(info.deviceId, feature: .feature_hr)
            backend.bleSdkFeatureReady(info.deviceId, feature: .feature_polar_online_streaming)
        }
    }

    private func drainMainQueue() async {
        await withCheckedContinuation { continuation in
            DispatchQueue.main.async { continuation.resume() }
        }
    }

    @MainActor
    func test_streamRestart_queuedHealthyPacketCannotCancelReplacement() async {
        let sensor = Sensor()
        let backend = sensor.makeBackend()
        let restarted = expectation(description: "HR resubscribed")
        sensor.onHRRestart = { restarted.fulfill() }
        sensor.announceConnection(to: backend)
        await drainMainQueue()

        // Hold the main queue until the packet has queued its healthy callback,
        // then schedule the replacement before that callback can run.
        sensor.heartRate.onNext([(60, 0, 0, [1000], true, true, true)])
        backend.drainPendingEvents()
        backend.restartStream(.hr, reason: "test stall")
        backend.restartStream(.hr, reason: "duplicate")
        await fulfillment(of: [restarted], timeout: 4)

        XCTAssertEqual(sensor.starts, [.hr: 2, .ecg: 1, .acc: 1])
        XCTAssertEqual(sensor.disconnects, 0)
    }

    @MainActor
    func test_stalledSettings_reconnectWaitsForCloseAndRebuildsAllStreamsOnce() async {
        let sensor = Sensor()
        sensor.blockedSettings = .ecg
        let backend = sensor.makeBackend()
        var events: [BluetoothLifecycleEvent] = []
        let subscription = backend.lifecyclePublisher.sink { events.append($0) }
        defer { subscription.cancel() }
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        XCTAssertEqual(sensor.starts, [.hr: 1, .acc: 1])

        backend.restartStream(.ecg, reason: "settings pending")
        backend.reconnectAfterStall(generation: 1)
        backend.reconnectAfterStall(generation: 1)
        XCTAssertEqual(sensor.disconnects, 1)
        XCTAssertEqual(sensor.connects, 0)
        backend.deviceDisconnected(sensor.info, pairingError: false)
        backend.deviceDisconnected(sensor.info, pairingError: false)
        await drainMainQueue()
        XCTAssertEqual(sensor.connects, 1)

        sensor.blockedSettings = nil
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        backend.reconnectAfterStall(generation: 1)
        XCTAssertEqual(sensor.disconnects, 1)
        XCTAssertEqual(sensor.starts, [.hr: 2, .ecg: 1, .acc: 2])
        XCTAssertEqual(events, [
            .connected(generation: 1),
            .disconnected(generation: 1, pairingError: false),
            .connected(generation: 2)
        ])
    }

    @MainActor
    func test_reconnect_silentConnectRetriesUntilConfirmed() async throws {
        let sensor = Sensor()
        let backend = sensor.makeBackend()
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        backend.reconnectAfterStall(generation: 1)
        backend.deviceDisconnected(sensor.info, pairingError: false)
        await drainMainQueue()
        XCTAssertEqual(sensor.connects, 1)

        // connect() returned normally, but the SDK never opened the link.
        for expectedAttempts in 2...3 {
            let retry = try XCTUnwrap(sensor.reconnectTimeouts.last)
            XCTAssertEqual(retry.delay, 30)
            XCTAssertFalse(retry.work.isCancelled)
            retry.work.perform()
            XCTAssertEqual(sensor.connects, expectedAttempts)
            XCTAssertTrue(retry.work.isCancelled)
        }
        XCTAssertEqual(sensor.disconnects, 1)

        let pending = try XCTUnwrap(sensor.reconnectTimeouts.last)
        backend.deviceConnecting(sensor.info)
        await drainMainQueue()
        XCTAssertFalse(pending.work.isCancelled)
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        XCTAssertTrue(pending.work.isCancelled)
        XCTAssertEqual(sensor.starts, [.hr: 2, .ecg: 2, .acc: 2])
    }

    @MainActor
    func test_reconnect_lateCloseRetriesOnceAndManualDisconnectStopsRetries() async throws {
        let sensor = Sensor()
        let backend = sensor.makeBackend()
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        backend.reconnectAfterStall(generation: 1)
        let fallback = try XCTUnwrap(sensor.reconnectTimeouts.last)
        XCTAssertEqual(fallback.delay, 5)
        fallback.work.perform()
        XCTAssertEqual(sensor.connects, 1)

        // The fallback raced with a slow close. Only the first close callback
        // should prompt a fresh attempt now that the device is disconnected.
        let beforeClose = try XCTUnwrap(sensor.reconnectTimeouts.last)
        backend.deviceDisconnected(sensor.info, pairingError: false)
        backend.deviceDisconnected(sensor.info, pairingError: false)
        await drainMainQueue()
        XCTAssertTrue(beforeClose.work.isCancelled)
        XCTAssertEqual(sensor.connects, 2)
        let retry = try XCTUnwrap(sensor.reconnectTimeouts.last)
        XCTAssertFalse(retry.work.isCancelled)
        backend.disconnect()
        XCTAssertTrue(retry.work.isCancelled)
        backend.deviceDisconnected(sensor.info, pairingError: false)
        await drainMainQueue()
        XCTAssertEqual(sensor.connects, 2)
    }

    @MainActor
    func test_reconnect_unexpectedLinkLossLeavesReconnectionToSDK() async {
        let sensor = Sensor()
        let backend = sensor.makeBackend()
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        backend.deviceDisconnected(sensor.info, pairingError: false)
        await drainMainQueue()
        backend.reconnectAfterStall(generation: 1)
        XCTAssertEqual(sensor.connects, 0)
        XCTAssertEqual(sensor.disconnects, 0)

        sensor.announceConnection(to: backend)
        await drainMainQueue()
        XCTAssertEqual(sensor.starts, [.hr: 2, .ecg: 2, .acc: 2])
    }

    @MainActor
    func test_reconnect_manualDisconnectCancelsPendingReopen() async {
        let sensor = Sensor()
        let backend = sensor.makeBackend()
        sensor.announceConnection(to: backend)
        await drainMainQueue()
        backend.reconnectAfterStall(generation: 1)
        backend.disconnect()
        backend.deviceDisconnected(sensor.info, pairingError: false)
        await drainMainQueue()
        XCTAssertEqual(sensor.connects, 0)
    }
}
