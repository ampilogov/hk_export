import CoreBluetooth
import Foundation
import XCTest
@testable import fitness_exporter

final class TreadmillBluetoothTests: XCTestCase {
    func test_treadmillDiscovery_excludesHeartRateModeEvenWhenAdvertised() {
        // On the iPhone, 2A37 notifications replaced both 2ACD and FFF1 streams.
        XCTAssertEqual(TreadmillBluetooth.serviceIDs, ["1826", "FFF0", "180A"])
        XCTAssertFalse(TreadmillBluetooth.serviceIDs.contains("180D"))
        XCTAssertEqual(TreadmillBluetooth.required, ["2ACD", "2ADA", "2AD9"])
    }

    func test_subscribeToEveryPassiveWorkoutFeed_withoutRequiringOptionalFeedsForControl() {
        for service in ["1826", "FFF0"] {
            XCTAssertTrue(TreadmillBluetooth.subscribes(service: service, properties: [.read, .notify]))
            XCTAssertTrue(TreadmillBluetooth.subscribes(service: service, properties: [.indicate, .write]))
            XCTAssertFalse(TreadmillBluetooth.subscribes(service: service, properties: [.write]))
        }
        XCTAssertFalse(TreadmillBluetooth.subscribes(service: "180D", properties: [.notify]))
    }

    func test_encoding_isLittleEndianWithinModelLimits() {
        XCTAssertEqual(TreadmillCommand.start.bytes, Data([7]))
        XCTAssertEqual(TreadmillCommand.pause.bytes, Data([8, 2]))
        XCTAssertEqual(TreadmillCommand.stop.bytes, Data([8, 1]))
        XCTAssertEqual(TreadmillCommand.speed(0.96).bytes, Data([2, 0x60, 0]))
        XCTAssertEqual(TreadmillCommand.speed(3.86).bytes, Data([2, 0x82, 1]))
        XCTAssertEqual(TreadmillCommand.speed(6.11).bytes, Data([2, 0x63, 2]))
        XCTAssertEqual(TreadmillCommand.incline(15).bytes, Data([3, 150, 0]))
        for invalid in [Double.infinity, .nan, -1, 0.95, 6.12] {
            XCTAssertNil(TreadmillCommand.speed(invalid).bytes)
        }
        for invalid in [Double.infinity, .nan, -1, 1.5, 16] {
            XCTAssertNil(TreadmillCommand.incline(invalid).bytes)
        }
    }

    func test_serialization_requiresBothIndicationAndWriteAcknowledgement() {
        var queue = TreadmillCommandQueue()
        XCTAssertTrue(queue.enqueue(.start))
        XCTAssertEqual(queue.next(fresh: true), Data([0]))
        queue.indicate(Data([0x80, 0, 1]))
        queue.complete()
        XCTAssertFalse(queue.hasControl)
        XCTAssertNil(queue.next(fresh: true))
        queue.acknowledge()
        queue.complete()
        XCTAssertTrue(queue.hasControl)
        XCTAssertEqual(queue.next(fresh: true), Data([7]))
        queue.acknowledge()
        for bad in [[0x80, 7], [0x80, 2, 1], [0, 7, 1], [0x80, 7, 1, 0]] as [[UInt8]] {
            queue.indicate(Data(bad))
            queue.complete()
            XCTAssertNotNil(queue.current)
            XCTAssertNil(queue.confirming)
        }
        queue.indicate(Data([0x80, 7, 1]))
        queue.complete()
        XCTAssertEqual(queue.confirming, .start)
        queue.measured()
        XCTAssertNil(queue.pending)
    }

    func test_coalescing_keepsLatestTargetOfEachKind() {
        var queue = TreadmillCommandQueue()
        for command in [TreadmillCommand.speed(1), .incline(2), .speed(3), .incline(4)] {
            XCTAssertTrue(queue.enqueue(command))
        }
        XCTAssertEqual(queue.waiting, [.speed(3), .incline(4)])
        XCTAssertTrue(queue.enqueue(.pause))
        XCTAssertEqual(queue.waiting, [.pause])
        XCTAssertFalse(queue.enqueue(.start))
        XCTAssertTrue(queue.enqueue(.stop))
        XCTAssertTrue(queue.enqueue(.stop))
        XCTAssertFalse(queue.enqueue(.speed(2)))
        XCTAssertFalse(queue.enqueue(.pause))
        XCTAssertEqual(queue.waiting, [.stop])
    }

    func test_freshStart_setsMinimumSpeedBeforeStarting() {
        var queue = preparingStart()
        XCTAssertEqual(queue.pending, .start)
        XCTAssertFalse(queue.observeSpeedTarget(0.96))
        queue.indicate(Data([0x80, 2, 1]))
        XCTAssertNil(queue.next(fresh: true))
        queue.acknowledge()
        queue.complete()
        XCTAssertEqual(queue.next(fresh: true), Data([7]))
    }

    func test_freshStart_abortsIfMinimumSpeedRejectedOrSuperseded() {
        for scenario in 0...4 {
            var queue = preparingStart()
            switch scenario {
            case 0: queue.observeStatus(.stopped)
            case 1: queue.observeStatus(.countdown)
            case 2: queue.cancelMotionRequests()
            case 3: XCTAssertTrue(queue.observeSpeedTarget(3.86))
            default: break
            }
            queue.acknowledge()
            queue.indicate(Data([0x80, 2, scenario == 4 ? 3 : 1]))
            queue.complete()
            XCTAssertNil(queue.next(fresh: true))
            XCTAssertNil(queue.pending)
        }
    }

    func test_freshStart_pauseOrStopSupersedesPendingStart() {
        for intervention in [TreadmillCommand.pause, .stop] {
            var queue = preparingStart()
            XCTAssertTrue(queue.enqueue(intervention))
            queue.acknowledge()
            queue.indicate(Data([0x80, 2, 1]))
            queue.complete()
            XCTAssertEqual(queue.next(fresh: true), intervention.bytes)
            XCTAssertTrue(queue.waiting.isEmpty)
        }
    }

    private func preparingStart() -> TreadmillCommandQueue {
        var queue = TreadmillCommandQueue()
        XCTAssertTrue(queue.enqueue(.start, freshStart: true))
        XCTAssertEqual(queue.pending, .start)
        XCTAssertEqual(queue.next(fresh: true), Data([0]))
        queue.acknowledge()
        queue.indicate(Data([0x80, 0, 1]))
        queue.complete()
        XCTAssertEqual(queue.next(fresh: true), Data([2, 0x60, 0]))
        return queue
    }

    func test_priority_stopSupersedesAdjustmentsButDoesNotOverlapWrites() {
        var queue = authorizedQueue(.speed(2))
        XCTAssertNotNil(queue.next(fresh: true))
        XCTAssertTrue(queue.enqueue(.speed(3)))
        XCTAssertTrue(queue.enqueue(.stop))
        XCTAssertNil(queue.next(fresh: true))
        queue.acknowledge()
        queue.indicate(Data([0x80, 2, 4]))
        queue.complete()
        XCTAssertEqual(queue.next(fresh: false), Data([8, 1]))
    }

    func test_staleTelemetryAndRemoteHalt_cancelQueuedMotion() {
        var stale = authorizedQueue(.start)
        XCTAssertNil(stale.next(fresh: false))
        XCTAssertNil(stale.next(fresh: true))
        var halted = authorizedQueue(.start)
        halted.observeStatus(.stopped)
        XCTAssertNil(halted.next(fresh: true))
        var started = authorizedQueue(.start)
        started.observeStatus(.countdown)
        XCTAssertNil(started.next(fresh: true))
    }

    func test_repeatedRemoteHalt_cancelsStartWhileWaitingForControl() throws {
        for bytes in [Data([2, 1]), Data([2, 2])] {
            let halt = try XCTUnwrap(TreadmillPacket.decode("2ADA", bytes))
            var queue = TreadmillCommandQueue()
            queue.observeStatus(halt)
            XCTAssertTrue(queue.enqueue(.start, freshStart: halt == .stopped))
            XCTAssertEqual(queue.next(fresh: true), Data([0]))
            queue.observeStatus(halt)
            queue.acknowledge()
            queue.indicate(Data([0x80, 0, 1]))
            queue.complete()
            XCTAssertNil(queue.next(fresh: true))
            XCTAssertNil(queue.pending)
        }
    }

    func test_vendorPause_cannotConfirmAnFTMSProcedure() {
        var queue = authorizedQueue(.pause)
        XCTAssertEqual(queue.next(fresh: true), TreadmillCommand.pause.bytes)
        queue.acknowledge()
        queue.observeStatus(.paused, isFTMS: false)
        XCTAssertFalse(queue.retireObservedTransition())
    }

    func test_remoteStop_cannotBeUndoneByDelayedStartAcknowledgement() {
        var queue = authorizedQueue(.start)
        XCTAssertEqual(queue.next(fresh: true), Data([7]))
        XCTAssertTrue(queue.enqueue(.speed(2)))
        queue.observeStatus(.stopped)
        queue.acknowledge()
        queue.indicate(Data([0x80, 7, 1]))
        queue.complete()
        XCTAssertNil(queue.confirming)
        XCTAssertNil(queue.next(fresh: true))
    }

    func test_delayedProcedureReply_requiresDeliveryAndMatchingMachineTransition() {
        let transitions: [(TreadmillCommand, TreadmillPacket)] = [
            (.start, .countdown), (.stop, .stopped), (.pause, .paused)
        ]
        for (command, event) in transitions {
            var queue = authorizedQueue(command)
            XCTAssertEqual(queue.next(fresh: true), command.bytes)
            queue.observeStatus(event)
            XCTAssertFalse(queue.retireObservedTransition())
            queue.acknowledge()
            XCTAssertTrue(queue.retireObservedTransition())
            XCTAssertNil(queue.pending)
            XCTAssertNil(queue.next(fresh: true))
            queue.indicate(Data([0x80, command.bytes!.first!, 1]))
            XCTAssertNil(queue.pending)
        }
    }

    func test_missingControlGrant_cannotBeBypassedByAnotherMachinesStatus() {
        var queue = TreadmillCommandQueue()
        XCTAssertTrue(queue.enqueue(.speed(1.13)))
        XCTAssertEqual(queue.next(fresh: true), Data([0]))
        queue.acknowledge()
        XCTAssertTrue(queue.enqueue(.stop))
        queue.observeStatus(.paused)
        XCTAssertFalse(queue.retireObservedTransition())
        XCTAssertFalse(queue.hasControl)
        XCTAssertEqual(queue.waiting, [.stop])
        queue.indicate(Data([0x80, 0, 1]))
        queue.complete()
        XCTAssertEqual(queue.next(fresh: false), TreadmillCommand.stop.bytes)
    }

    func test_delayedStartResponse_onlyAllowsQueuedHalt() {
        var queue = authorizedQueue(.start)
        XCTAssertEqual(queue.next(fresh: true), Data([7]))
        queue.acknowledge()
        queue.observeStatus(.paused)
        XCTAssertFalse(queue.retireObservedTransition())
        queue.observeStatus(.countdown)
        XCTAssertTrue(queue.enqueue(.stop))
        XCTAssertTrue(queue.retireObservedTransition())
        XCTAssertEqual(queue.next(fresh: false), TreadmillCommand.stop.bytes)
        queue.indicate(Data([0x80, 7, 1]))
        XCTAssertNil(queue.current?.result)
    }

    func test_controlDenied_dropsPendingStart() {
        var queue = TreadmillCommandQueue()
        XCTAssertTrue(queue.enqueue(.start))
        XCTAssertEqual(queue.next(fresh: true), Data([0]))
        queue.indicate(Data([0x80, 0, 5]))
        queue.acknowledge()
        queue.complete()
        XCTAssertNil(queue.pending)
        XCTAssertFalse(queue.hasControl)
        XCTAssertNil(queue.next(fresh: true))
    }

    func test_screenLock_cancelsMotionWhilePreservingPauseAndStop() {
        for command in [TreadmillCommand.start, .speed(2), .incline(12), .pause, .stop] {
            var queue = authorizedQueue(command)
            queue.cancelMotionRequests()
            XCTAssertEqual(queue.next(fresh: true), command.reducesMotion ? command.bytes : nil)
        }
    }

    func test_rejectedAdjustment_doesNotCancelOneTouchPause() {
        var queue = authorizedQueue(.incline(1))
        XCTAssertNotNil(queue.next(fresh: true))
        XCTAssertTrue(queue.enqueue(.pause))
        queue.acknowledge()
        queue.indicate(Data([0x80, 3, 3]))
        queue.complete()
        XCTAssertEqual(queue.next(fresh: false), TreadmillCommand.pause.bytes)
    }

    func test_remotePause_preservesFinishDuringAndAfterStopWrite() {
        var queue = authorizedQueue(.stop)
        queue.observeStatus(.paused)
        XCTAssertEqual(queue.next(fresh: true), TreadmillCommand.stop.bytes)
        queue.observeStatus(.paused)
        queue.acknowledge()
        queue.indicate(Data([0x80, 8, 1]))
        queue.complete()
        queue.observeStatus(.paused)
        XCTAssertEqual(queue.confirming, .stop)
        queue.observeStatus(.stopped)
        XCTAssertNil(queue.pending)
    }

    private func authorizedQueue(_ command: TreadmillCommand) -> TreadmillCommandQueue {
        var queue = TreadmillCommandQueue()
        XCTAssertTrue(queue.enqueue(command))
        XCTAssertEqual(queue.next(fresh: true), Data([0]))
        queue.acknowledge()
        queue.indicate(Data([0x80, 0, 1]))
        queue.complete()
        return queue
    }
}

final class TreadmillHeartRateTests: XCTestCase {
    func test_contactFlags_distinguishUnsupportedAndOffSkin() throws {
        for flags in [UInt8(0), 2] {
            let sample = try XCTUnwrap(GenericBackend.heartRateSample(from: Data([flags, 70])))
            XCTAssertEqual(sample.contactSupported, false)
            XCTAssertNil(sample.contactDetected)
        }
        let offSkin = try XCTUnwrap(GenericBackend.heartRateSample(from: Data([4, 71])))
        XCTAssertEqual(offSkin.contactSupported, true)
        XCTAssertEqual(offSkin.contactDetected, false)
        let wearing = try XCTUnwrap(GenericBackend.heartRateSample(from: Data([6, 72])))
        XCTAssertEqual(wearing.contactSupported, true)
        XCTAssertEqual(wearing.contactDetected, true)
        XCTAssertEqual(wearing.value, 72)
    }

    func test_heartRatePacket_decodesWideFieldsAndRejectsIncompleteReads() throws {
        let packet = Data([0x1f, 0x34, 0x01, 0x78, 0x56, 0, 4, 0, 2])
        for length in 0..<packet.count where length != 7 {
            XCTAssertNil(GenericBackend.heartRateSample(from: packet.prefix(length)))
        }
        XCTAssertNil(GenericBackend.heartRateSample(from: Data([0])))
        let sample = try XCTUnwrap(GenericBackend.heartRateSample(from: packet))
        XCTAssertEqual(sample.value, 0x134)
        XCTAssertEqual(sample.energyExpended, 0x5678)
        XCTAssertEqual(sample.rrIntervals, [1, 0.5])
    }
}
