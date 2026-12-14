import Combine
import CoreBluetooth
import Foundation
import UIKit
import UserNotifications

enum TreadmillCommand: Equatable {
    case start, pause, stop
    case speed(Double)   // km/h
    case incline(Double) // percentage points

    // Hard bounds from this model's 2AD4/2AD5 characteristics. Reject invalid
    // input before converting to fixed-width integers, including NaN/Inf.
    var bytes: Data? {
        switch self {
        case .start: return Data([0x07])
        case .pause: return Data([0x08, 0x02])
        case .stop: return Data([0x08, 0x01])
        case .speed(let value):
            guard (0.96...6.11).contains(value) else { return nil }
            let raw = UInt16((value * 100).rounded())
            return Data([0x02, UInt8(truncatingIfNeeded: raw), UInt8(raw >> 8)])
        case .incline(let value):
            guard (0...15).contains(value), value.rounded() == value else { return nil }
            return Data([0x03, UInt8(value * 10), 0])
        }
    }

    var reducesMotion: Bool { self == .stop || self == .pause }
}

/// An ATT write response and an FTMS procedure response are independent.
/// Neither is proof of actual belt movement. Accept the two in either order.
struct TreadmillProcedure {
    let command: TreadmillCommand? // nil requests control
    let bytes: Data
    private(set) var delivered = false
    private(set) var result: UInt8?

    init?(_ command: TreadmillCommand?) {
        self.command = command
        if let command {
            guard let bytes = command.bytes else { return nil }
            self.bytes = bytes
        } else {
            bytes = Data([0])
        }
    }

    var completedResult: UInt8? { delivered ? result : nil }
    mutating func acknowledge() { delivered = true }

    mutating func indicate(_ data: Data) {
        guard result == nil, data.count == 3, data.starts(with: [0x80, bytes[0]]) else { return }
        result = data[data.startIndex + 2]
    }
}

struct TreadmillCommandQueue {
    private(set) var waiting: [TreadmillCommand] = []
    private(set) var current: TreadmillProcedure?
    private(set) var hasControl = false
    private(set) var confirming: TreadmillCommand?
    private var interrupted = false

    var pending: TreadmillCommand? { waiting.last ?? current?.command ?? confirming }

    mutating func enqueue(_ command: TreadmillCommand, freshStart: Bool = false) -> Bool {
        guard let opcode = command.bytes?.first else { return false }
        if pending == .stop { return command == .stop }
        if command == .start {
            guard pending == nil else { return false }
            // Follow the observed TM12GY start sequence. Resume uses 07 alone.
            // Keep .start last so Pause and Finish remain available at every step.
            waiting = freshStart ? [.speed(0.96), .start] : [.start]
            return true
        }
        if command.reducesMotion {
            waiting.removeAll()
            confirming = nil
        } else {
            guard pending?.reducesMotion != true, !waiting.contains(.start) else { return false }
            waiting.removeAll { $0.bytes?.first == opcode }
        }
        if current?.command != command { waiting.append(command) }
        return true
    }

    mutating func next(fresh: Bool) -> Data? {
        guard current == nil, let first = waiting.first else { return nil }
        guard fresh || first.reducesMotion else {
            waiting.removeAll()
            return nil
        }
        interrupted = false
        current = TreadmillProcedure(hasControl ? waiting.removeFirst() : nil)
        return current?.bytes
    }

    mutating func acknowledge() { current?.acknowledge() }
    mutating func indicate(_ data: Data) { current?.indicate(data) }

    mutating func complete() {
        guard let procedure = current, let result = procedure.completedResult else { return }
        current = nil
        guard result == 1 else {
            if result == 5 { hasControl = false }
            if procedure.command == nil { waiting.removeAll() }
            else { cancelMotionRequests() }
            return
        }
        guard let command = procedure.command else {
            hasControl = true
            return
        }
        if !interrupted, !waiting.contains(where: { $0.reducesMotion }), command.reducesMotion || command == .start {
            confirming = command
        }
    }

    mutating func measured() { confirming = nil }

    // Never let queued adjustments escape after the physical remote intervenes.
    // Keep the current procedure until both responses arrive to avoid opcode aliasing.
    mutating func remoteHalt(stopped: Bool = true) {
        waiting.removeAll { stopped || $0 != .stop }
        interrupted = stopped || current?.command != .stop
        if stopped || confirming != .stop { confirming = nil }
    }

    mutating func cancelMotionRequests() {
        waiting.removeAll { !$0.reducesMotion }
    }

    mutating func observedStart() {
        if waiting.contains(.start) { waiting.removeAll() }
    }

    mutating func observeSpeedTarget(_ speed: Double) -> Bool {
        // A remote override during preparation invalidates our starting speed.
        guard waiting.contains(.start),
              waiting.contains(.speed(0.96)) || current?.command == .speed(0.96),
              abs(speed - 0.96) > 0.01 else { return false }
        waiting.removeAll()
        return true
    }
}

/// All Core Bluetooth callbacks and UI access run on the main queue. The session
/// owner installs the callbacks before begin(), including on background launch.
final class TreadmillBluetooth: NSObject, ObservableObject {
    @Published private(set) var paired = false
    @Published private(set) var candidateID: UUID?
    @Published private(set) var connection = "Not paired"
    @Published private(set) var connected = false
    @Published private(set) var isReady = false
    @Published private(set) var canStop = false
    @Published private(set) var issue: String?
    @Published private(set) var pendingCommand: TreadmillCommand?

    var onPacket: ((String, String, Data) -> Void)?
    var onIdentity: ((TreadmillDevice) -> Void)?
    var onLog: ((String, String?, String?, Data?, String?) -> Void)?
    var onDisconnect: (() -> Void)?
    var onCommandFailed: ((TreadmillCommand) -> Void)?

    private static let identityKey = "TM12GY.peripheralIdentifier"
    // Subscribe only to the passive workout feeds. HRV owns external HR sensors.
    static let serviceIDs: Set<String> = ["1826", "FFF0", "180A"]
    private let ftms = CBUUID(string: "1826")
    private let required: Set<String> = ["2ACD", "2ADA", "2AD9"]
    private var identity: UUID?
    private var central: CBCentralManager!
    private var peripheral: CBPeripheral?
    private var candidate: CBPeripheral?
    @Published private(set) var pairing = false
    private var pairingTimeout: DispatchWorkItem?
    private var retryDelay = 1.0
    private var attemptTimeout: DispatchWorkItem?
    private var attemptGeneration = 0
    private var returning: AnyCancellable?
    @Published private(set) var lastConnectionEvent = "No attempts yet"

    private func trace(_ message: String) {
        lastConnectionEvent = message
        CustomLogger.log("[Treadmill] \(message)")
    }

    private func cancelDeadline() {
        attemptTimeout?.cancel()
        attemptTimeout = nil
        attemptGeneration += 1
    }

    private func monitorAttempt(after seconds: Double) {
        cancelDeadline()
        let generation = attemptGeneration
        let timeout = DispatchWorkItem { [weak self] in
            guard let self, self.attemptGeneration == generation, self.paired, !self.connected,
                  self.central.state == .poweredOn else { return }
            self.attemptTimeout = nil
            // Leave an outstanding iOS request in place while suspended.
            guard UIApplication.shared.applicationState == .active else { return }
            if self.peripheral?.state == .connected, let device = self.peripheral {
                self.discover(device)
            } else if self.central.isScanning {
                self.connection = "Out of range"
                self.issue = "TM12GY not found. Check power and other Bluetooth connections."
                self.trace("No matching advertisement. Continuing scan.")
            } else {
                self.trace("Connection timed out. Scanning again.")
                self.issue = "No response. Check for another connected device."
                self.scanKnown()
            }
        }
        attemptTimeout = timeout
        DispatchQueue.main.asyncAfter(deadline: .now() + seconds, execute: timeout)
    }

    func retry() {
        guard paired, !connected, central.state == .poweredOn else { return }
        issue = nil
        retryDelay = 1
        trace("Manual retry")
        scanKnown()
    }

    private func scanKnown() {
        guard !connected, identity != nil, central.state == .poweredOn else { return }
        cancelDeadline()
        if central.isScanning { central.stopScan() }
        if let old = peripheral {
            peripheral = nil
            old.delegate = nil
            if old.state != .disconnected { central.cancelPeripheralConnection(old) }
        }
        connection = "Searching"
        central.scanForPeripherals(withServices: [ftms])
        monitorAttempt(after: 12)
    }
    private var watchdog: Timer?
    private var connectedAt: TimeInterval = 0
    private var lastSample: TimeInterval?
    private var lastSpeed: Double?
    private var lastStatus: TreadmillPacket?
    private var resigning: AnyCancellable?
    private var subscriptions = Set<String>()
    private var control: CBCharacteristic?

    private var commands = TreadmillCommandQueue()
    private var sentAt: TimeInterval?
    private var acceptedAt: TimeInterval?
    private var workoutActive = false
    // A link loss after sending 07 or observing a remote countdown is
    // actionable even before a first moving sample creates the workout.
    private var awaitingMovement = false
    private var warningScheduled = false
    private var lastWarning: TimeInterval?
    private let alertID = "TM12GY.disconnect"
    private var now: TimeInterval { Double(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9 }
    private var fresh: Bool { lastSample.map { now - $0 < 3 } ?? false }

    func begin() {
        guard central == nil else { return }
        resigning = NotificationCenter.default.publisher(for: UIApplication.willResignActiveNotification)
            .sink { [weak self] _ in
                guard let self else { return }
                self.commands.cancelMotionRequests()
                self.pendingCommand = self.commands.pending
            }
        returning = NotificationCenter.default.publisher(for: UIApplication.didBecomeActiveNotification)
            .sink { [weak self] _ in
                guard let self, self.paired, !self.connected, self.central.state == .poweredOn,
                      self.attemptTimeout == nil else { return }
                self.monitorAttempt(after: 8)
            }
        identity = UserDefaults.standard.string(forKey: Self.identityKey).flatMap(UUID.init(uuidString:))
        paired = identity != nil
        if let identity { onIdentity?(TreadmillDevice(id: identity, name: "TM12GY")) }
        central = CBCentralManager(delegate: self, queue: .main, options: [
            CBCentralManagerOptionRestoreIdentifierKey: "TM12GY.central",
            CBCentralManagerOptionShowPowerAlertKey: false,
        ])
    }

    func pair() {
        guard !paired, central?.state == .poweredOn else {
            issue = "Enable Bluetooth and allow access in Settings."
            return
        }
        cancelPairing()
        pairing = true
        issue = nil
        connection = "Searching for TM12GY"
        central.scanForPeripherals(withServices: [ftms])
        let timeout = DispatchWorkItem { [weak self] in
            guard let self, self.pairing else { return }
            self.cancelPairing()
            self.issue = "TM12GY not found. Turn it on nearby and retry."
        }
        pairingTimeout = timeout
        DispatchQueue.main.asyncAfter(deadline: .now() + 20, execute: timeout)
    }

    func cancelPairing() {
        guard !paired else { return }
        pairingTimeout?.cancel()
        pairingTimeout = nil
        pairing = false
        candidate = nil
        candidateID = nil
        if central?.state == .poweredOn { central.stopScan() }
        connection = "Not paired"
    }

    func confirmPairing(_ id: UUID) {
        guard !paired, let candidate, candidate.identifier == id, central.state == .poweredOn else { return }
        cancelPairing()
        UserDefaults.standard.set(id.uuidString, forKey: Self.identityKey)
        identity = id
        paired = true
        UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound]) { _, _ in }
        connect(candidate)
    }

    func forget() {
        guard !workoutActive, !awaitingMovement, pendingCommand == nil, (lastSpeed ?? 0) == 0 else {
            issue = "Finish your workout before forgetting the treadmill."
            return
        }
        UserDefaults.standard.removeObject(forKey: Self.identityKey)
        identity = nil
        paired = false
        if central?.state == .poweredOn, let peripheral { central.cancelPeripheralConnection(peripheral) }
        resetLink(reason: "Forgot treadmill")
        cancelPairing()
        issue = nil
    }

    func setWorkoutActive(_ active: Bool) {
        workoutActive = active
        awaitingMovement = false
        if !active { clearWarning() }
        else if !connected { warnIfNeeded() }
    }

    /// Both remote FTMS events and repeated FitShow status frames arrive here.
    /// A repeated idle status must not erase a start waiting on a control grant.
    func observeMachine(_ event: TreadmillPacket) {
        let packet: TreadmillPacket
        if case .vendorPause = event { packet = .paused } else { packet = event }
        guard packet != lastStatus else { return }
        switch packet {
        case .stopped, .paused:
            awaitingMovement = false
            commands.remoteHalt(stopped: packet == .stopped)
        case .countdown:
            awaitingMovement = true
            commands.observedStart()
        case .targetSpeed(let value):
            if commands.observeSpeedTarget(value) {
                issue = "Starting speed changed. Check the treadmill before starting again."
            }
            if pendingCommand != commands.pending { pendingCommand = commands.pending }
            return
        case .measurement(let speed, _, _, _, _) where speed > 0:
            awaitingMovement = false
            commands.observedStart()
            lastStatus = nil
            if pendingCommand != commands.pending { pendingCommand = commands.pending }
            return
        default: return
        }
        lastStatus = packet
        pendingCommand = commands.pending
    }

    func report(speed: Double, incline: Double?, paused: Bool?) {
        guard connected, speed.isFinite, incline?.isFinite != false else { return }
        lastSample = now
        lastSpeed = speed
        if speed == 0, paused == false, lastStatus == nil { lastStatus = .stopped }
        clearWarning()
        updateReadiness()
        // Never query FitShow FFF2 on pause. After the 02 52 reply this firmware
        // stops both 2ACD and FFF1 notifications until the next connection.
        guard let confirming = commands.confirming else { return }
        // Pause and stop both produce zero before their distinct status events.
        // Only an explicit stopped status can end the workout.
        if (confirming == .start && speed > 0) || (confirming == .pause && speed == 0 && paused == true) {
            commands.measured()
            pendingCommand = commands.pending
        }
    }

    @discardableResult
    func send(_ command: TreadmillCommand, freshStart: Bool = false) -> Bool {
        guard canStop, peripheral?.state == .connected,
              command.reducesMotion || (fresh && UIApplication.shared.applicationState == .active),
              command != .start || lastSpeed == 0,
              commands.enqueue(command, freshStart: freshStart) else {
            issue = "Command unavailable. Check treadmill state and use the remote if needed."
            return false
        }
        issue = nil
        pump()
        return true
    }

    private func pump() {
        guard canStop, let peripheral, peripheral.state == .connected, let control else { return }
        if let bytes = commands.next(fresh: fresh && UIApplication.shared.applicationState == .active) {
            sentAt = now
            if commands.current?.command == .start { awaitingMovement = true }
            onLog?("write", "1826", "2AD9", bytes, nil)
            peripheral.writeValue(bytes, for: control, type: .withResponse)
        }
        pendingCommand = commands.pending
    }

    private func processResponse() {
        // The watchdog timer may not have run while the process was suspended.
        if let sentAt, now - sentAt >= 4 {
            recover("Command timed out. Check belt movement and use the remote.")
            return
        }
        guard let result = commands.current?.completedResult else { return }
        let command = commands.current?.command ?? commands.pending
        commands.complete()
        sentAt = nil
        if result == 1 {
            acceptedAt = now
        } else {
            if command == .start, lastStatus != .countdown { awaitingMovement = false }
            issue = "Treadmill rejected command (FTMS \(result)). Check the console."
            if let command { onCommandFailed?(command) }
        }
        pump()
    }

    private func updateReadiness() {
        let subscribed = control != nil && required.isSubset(of: subscriptions)
        let ready = subscribed && fresh
        if canStop != subscribed { canStop = subscribed }
        if isReady != ready {
            isReady = ready
            trace(ready ? "Live measurements and controls ready" : "Waiting for fresh treadmill data")
        }
        let state = ready ? "Connected" : fresh ? "Monitoring" : "Waiting for data"
        if connection != state { connection = state }
        if ready { retryDelay = 1 }
    }

    private func tick() {
        guard connected else { return }
        updateReadiness()
        if !fresh { warnIfNeeded() }
        if let sentAt, now - sentAt >= 4 {
            recover("Command timed out. Check belt movement and use the remote.")
        } else if now - (lastSample ?? connectedAt) >= 8 {
            recover("Treadmill data interrupted. Check the console.")
        } else if !canStop && now - connectedAt > 12 && issue == nil {
            issue = "Controls unavailable. Use the physical remote."
        } else if let command = commands.confirming, let acceptedAt, now - acceptedAt > 15 {
            commands.measured()
            pendingCommand = commands.pending
            issue = "Movement not confirmed. Check the treadmill."
            onCommandFailed?(command)
        }
    }

    private func warnIfNeeded() {
        guard workoutActive || awaitingMovement, !warningScheduled,
              now - (lastWarning ?? -100) > 30 else { return }
        warningScheduled = true
        lastWarning = now
        let content = UNMutableNotificationContent()
        content.title = "Treadmill connection lost"
        content.body = "Check the belt and use the physical remote. Trying to reconnect."
        content.sound = .default
        let trigger = UNTimeIntervalNotificationTrigger(timeInterval: 2, repeats: false)
        UNUserNotificationCenter.current().add(
            UNNotificationRequest(identifier: alertID, content: content, trigger: trigger)
        ) { error in
            if let error { CustomLogger.log("[Treadmill] Alert failed: \(error)") }
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 2) { [weak self] in
            guard self?.warningScheduled == true, UIApplication.shared.applicationState == .active else { return }
            UINotificationFeedbackGenerator().notificationOccurred(.error)
        }
    }

    private func clearWarning() {
        guard warningScheduled else { return }
        warningScheduled = false
        if let lastWarning, now - lastWarning < 2 { self.lastWarning = nil }
        UNUserNotificationCenter.current().removePendingNotificationRequests(withIdentifiers: [alertID])
        UNUserNotificationCenter.current().removeDeliveredNotifications(withIdentifiers: [alertID])
    }
}

extension TreadmillBluetooth: CBCentralManagerDelegate {
    func centralManager(_ central: CBCentralManager, willRestoreState dict: [String: Any]) {
        // Do not issue any GATT requests until poweredOn. Restored peripherals
        // may already be subscribed, so attach the delegate as early as possible.
        let restored = dict[CBCentralManagerRestoredStatePeripheralsKey] as? [CBPeripheral] ?? []
        peripheral = restored.first { $0.identifier == identity }
        peripheral?.delegate = self
    }

    func centralManagerDidUpdateState(_ central: CBCentralManager) {
        trace("Bluetooth state \(central.state.rawValue), remembered device \(paired)")
        if central.state == .poweredOn {
            guard !connected else { return }
            reconnectKnown()
        } else {
            cancelPairing()
            resetLink(reason: "Bluetooth unavailable")
            connection = central.state == .unauthorized ? "Bluetooth access denied" : "Bluetooth off"
        }
    }

    private func reconnectKnown(delay: TimeInterval = 0) {
        guard central.state == .poweredOn else { return }
        if central.isScanning { central.stopScan() }
        guard let identity else {
            connection = "Not paired"
            return
        }
        if let known = peripheral ?? central.retrievePeripherals(withIdentifiers: [identity]).first {
            connect(known, delay: delay)
        } else {
            scanKnown()
        }
    }

    func centralManager(
        _ central: CBCentralManager, didDiscover device: CBPeripheral,
        advertisementData: [String: Any], rssi RSSI: NSNumber
    ) {
        if let identity {
            if device.identifier == identity, peripheral == nil, !connected {
                trace("Found remembered TM12GY (\(RSSI) dBm)")
                connect(device)
            }
            return
        }
        let name = advertisementData[CBAdvertisementDataLocalNameKey] as? String ?? device.name
        guard pairing, name == "TM12GY" else { return }
        central.stopScan()
        pairingTimeout?.cancel()
        pairing = false
        candidate = device
        candidateID = device.identifier
        connection = "Confirm TM12GY"
    }

    private func connect(_ device: CBPeripheral, delay: TimeInterval = 0) {
        guard central.state == .poweredOn, device.identifier == identity else { return }
        central.stopScan()
        peripheral = device
        device.delegate = self
        connection = delay > 0 ? "Reconnecting" : "Connecting"
        trace("\(connection), peripheral state \(device.state.rawValue)")
        monitorAttempt(after: delay + 10)
        switch device.state {
        case .connected: discover(device)
        case .disconnected:
            // Leave a pending request with iOS while a remembered machine is off.
            if delay > 0 {
                central.connect(device, options: [CBConnectPeripheralOptionStartDelayKey: Int(delay)])
            } else {
                central.connect(device)
            }
        case .connecting: break
        case .disconnecting:
            connection = "Reconnecting"
            monitorAttempt(after: 3)
        @unknown default: scanKnown()
        }
    }

    func centralManager(_ central: CBCentralManager, didConnect device: CBPeripheral) {
        guard device === peripheral, device.identifier == identity else {
            central.cancelPeripheralConnection(device)
            return
        }
        discover(device)
    }

    private func discover(_ device: CBPeripheral) {
        guard !connected else { return }
        cancelDeadline()
        trace("Link established. Discovering services.")
        connected = true
        connectedAt = now
        connection = "Reading treadmill"
        issue = nil
        let name = device.name.flatMap { $0.isEmpty ? nil : $0 } ?? "TM12GY"
        onIdentity?(TreadmillDevice(id: device.identifier, name: name))
        onLog?("connected", nil, nil, nil, device.identifier.uuidString)
        device.discoverServices(Self.serviceIDs.sorted().map { CBUUID(string: $0) })
        let timer = Timer(timeInterval: 0.5, repeats: true) { [weak self] _ in self?.tick() }
        RunLoop.main.add(timer, forMode: .common)
        watchdog = timer
    }

    func centralManager(
        _ central: CBCentralManager, didFailToConnect device: CBPeripheral, error: Error?
    ) {
        guard device === peripheral else { return }
        let reason = error?.localizedDescription ?? "Connection failed"
        issue = reason
        resetLink(reason: reason)
        scheduleReconnect()
    }

    func centralManager(
        _ central: CBCentralManager, didDisconnectPeripheral device: CBPeripheral, error: Error?
    ) {
        guard device === peripheral else { return }
        let radioLoss = connected
        resetLink(reason: error?.localizedDescription ?? "Disconnected")
        // The system can suspend us before a timer fires. Leave a pending
        // connect request with iOS in the same callback as a radio loss.
        if radioLoss { reconnectKnown() } else { scheduleReconnect() }
    }

    private func recover(_ reason: String) {
        issue = reason
        let device = peripheral
        resetLink(reason: reason)
        if let device, central.state == .poweredOn, device.state != .disconnected {
            // Wait for didDisconnect before reconnecting the same peripheral.
            peripheral = device
            central.cancelPeripheralConnection(device)
            monitorAttempt(after: 3)
            return
        }
        scheduleReconnect()
    }

    private func scheduleReconnect() {
        guard paired, central.state == .poweredOn else { return }
        let delay = retryDelay
        retryDelay = min(retryDelay * 2, 30)
        reconnectKnown(delay: delay)
    }

    private func resetLink(reason: String) {
        cancelDeadline()
        trace(reason)
        let wasConnected = connected
        watchdog?.invalidate()
        watchdog = nil
        peripheral?.delegate = nil
        peripheral = nil
        subscriptions.removeAll()
        control = nil
        lastSample = nil
        lastSpeed = nil
        lastStatus = nil
        sentAt = nil
        acceptedAt = nil
        commands = TreadmillCommandQueue()
        let interrupted = pendingCommand
        pendingCommand = nil
        canStop = false
        isReady = false
        connected = false
        connection = "Reconnecting"
        if wasConnected {
            onLog?("disconnected", nil, nil, nil, reason)
            if let interrupted { onCommandFailed?(interrupted) }
            onDisconnect?()
            warnIfNeeded()
        }
        awaitingMovement = false
    }
}

extension TreadmillBluetooth: CBPeripheralDelegate {
    func peripheral(_ device: CBPeripheral, didModifyServices invalidatedServices: [CBService]) {
        guard device === peripheral, connected else { return }
        recover("Treadmill services changed.")
    }

    func peripheral(_ device: CBPeripheral, didDiscoverServices error: Error?) {
        guard device === peripheral, connected else { return }
        guard error == nil, let services = device.services, services.contains(where: { $0.uuid == ftms }) else {
            recover(error?.localizedDescription ?? "Missing treadmill service.")
            return
        }
        for service in services where Self.serviceIDs.contains(service.uuid.uuidString) {
            device.discoverCharacteristics(nil, for: service)
        }
    }

    func peripheral(_ device: CBPeripheral, didDiscoverCharacteristicsFor service: CBService, error: Error?) {
        guard device === peripheral, connected else { return }
        let serviceID = service.uuid.uuidString
        guard Self.serviceIDs.contains(serviceID) else { return }
        if let error {
            onLog?("discoveryError", serviceID, nil, nil, error.localizedDescription)
            if service.uuid == ftms { recover(error.localizedDescription) }
            return
        }
        for characteristic in service.characteristics ?? [] {
            let id = characteristic.uuid.uuidString
            let properties = characteristic.properties
            if service.uuid == ftms, id == "2AD9", properties.contains(.write) { control = characteristic }
            if properties.contains(.notify) || properties.contains(.indicate) {
                if characteristic.isNotifying {
                    subscriptionChanged(characteristic, error: nil)
                } else {
                    onLog?("subscribe", serviceID, id, nil, nil)
                    device.setNotifyValue(true, for: characteristic)
                }
            }
            if properties.contains(.read) {
                onLog?("read", serviceID, id, nil, nil)
                device.readValue(for: characteristic)
            }
        }
    }

    func peripheral(
        _ device: CBPeripheral, didUpdateNotificationStateFor characteristic: CBCharacteristic, error: Error?
    ) {
        guard device === peripheral, connected else { return }
        subscriptionChanged(characteristic, error: error)
    }

    private func subscriptionChanged(_ characteristic: CBCharacteristic, error: Error?) {
        guard let service = characteristic.service else { return }
        let id = characteristic.uuid.uuidString
        let active = characteristic.isNotifying && error == nil
        onLog?("subscription", service.uuid.uuidString, id, nil, error?.localizedDescription ?? String(active))
        if service.uuid == ftms, required.contains(id) {
            guard active else {
                recover("Lost treadmill subscription \(id).")
                return
            }
            subscriptions.insert(id)
            updateReadiness()
        }
    }

    func peripheral(_ device: CBPeripheral, didWriteValueFor characteristic: CBCharacteristic, error: Error?) {
        guard device === peripheral, connected else { return }
        onLog?("writeResult", characteristic.service?.uuid.uuidString, characteristic.uuid.uuidString,
               nil, error?.localizedDescription ?? "ok")
        guard characteristic === control else { return }
        if let error {
            recover("Treadmill command delivery failed. \(error.localizedDescription)")
            return
        }
        commands.acknowledge()
        processResponse()
    }

    func peripheral(_ device: CBPeripheral, didUpdateValueFor characteristic: CBCharacteristic, error: Error?) {
        guard device === peripheral, let service = characteristic.service?.uuid.uuidString else { return }
        // Restored notifications can arrive before rediscovery. Capture them,
        // but never apply callbacks from a connection being torn down.
        guard device.state == .connected, connected || device.delegate === self else { return }
        let id = characteristic.uuid.uuidString
        guard let data = characteristic.value, error == nil else {
            onLog?("readError", service, id, nil, error?.localizedDescription)
            return
        }
        onLog?("received", service, id, data, nil)
        if service == "1826" {
            if id == "2AD9", characteristic === control {
                commands.indicate(data)
                processResponse()
            } else if id == "2ADA", let status = data.first {
                switch status {
                case 0x01, 0x03:
                    commands.remoteHalt()
                    pendingCommand = commands.pending
                case 0xff:
                    // FTMS Control Permission Lost. Never reissue pending motion.
                    recover("Treadmill control lost. Use the physical remote.")
                default: break
                }
            }
        }
        onPacket?(service, id, data)
    }
}
