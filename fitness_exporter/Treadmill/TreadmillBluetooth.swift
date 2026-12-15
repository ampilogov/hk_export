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
    private(set) var observedTransition = false

    mutating func observe(_ status: TreadmillPacket) {
        // An independent FTMS status can establish the belt transition even
        // when its procedure indication is delayed. Never infer control or a target.
        switch (command, status) {
        case (.start, .countdown), (.pause, .paused), (.stop, .stopped):
            observedTransition = true
        default: break
        }
    }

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
            // Keep .start last so Finish can supersede it at every step.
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

    mutating func observeStatus(_ status: TreadmillPacket, isFTMS: Bool = true) {
        if isFTMS { current?.observe(status) }
        // The remote can repeat a stop while a new start is waiting for control.
        // Process every halt, even if the last reported state was identical.
        switch status {
        case .paused, .stopped:
            let stopped = status == .stopped
            waiting.removeAll { stopped || $0 != .stop }
            interrupted = stopped || current?.command != .stop
            if stopped || confirming != .stop { confirming = nil }
        case .countdown:
            if waiting.contains(.start) { waiting.removeAll() }
        case .measurement(let speed, _, _, _, _) where speed > 0:
            if waiting.contains(.start) { waiting.removeAll() }
        default: break
        }
    }

    // Only retire an acknowledged transition with matching machine status.
    // Do not grant control, report a successful command or replay motion.
    mutating func retireObservedTransition() -> Bool {
        guard let procedure = current, procedure.delivered, procedure.observedTransition,
              procedure.result == nil || procedure.result == 1 else { return false }
        current = nil
        cancelMotionRequests()
        return true
    }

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

    mutating func cancelMotionRequests() {
        waiting.removeAll { !$0.reducesMotion }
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
    @Published private(set) var haltUnconfirmed = false
    @Published private(set) var haltDelayed = false
    private var haltRequestedAt: TimeInterval?
    @Published private(set) var pendingCommand: TreadmillCommand?

    var onPacket: ((String, String, Data) -> Void)?
    var onIdentity: ((TreadmillDevice) -> Void)?
    var onLog: ((String, String?, String?, Data?, String?) -> Void)?
    var onInterruption: (() -> Void)?
    var onCommandFailed: ((TreadmillCommand) -> Void)?

    private static let identityKey = "TM12GY.peripheralIdentifier"
    // Subscribe only to the passive workout feeds. HRV owns external HR sensors.
    static let serviceIDs: Set<String> = ["1826", "FFF0", "180A"]
    private let ftms = CBUUID(string: "1826")
    // Optional telemetry never gates control or forces a reconnect.
    static let required: Set<String> = ["2ACD", "2ADA", "2AD9"]

    static func subscribes(service: String, properties: CBCharacteristicProperties) -> Bool {
        (service == "1826" || service == "FFF0") && !properties.isDisjoint(with: [.notify, .indicate])
    }

    private var identity: UUID?
    var pairedID: UUID? { identity }
    private var central: CBCentralManager!
    @Published private(set) var engaged = false
    private var peripheral: CBPeripheral?
    private var candidate: CBPeripheral?
    private var retryDelay = 1.0
    private var attemptDeadline: TimeInterval?
    @Published private(set) var lastConnectionEvent = "No attempts yet"

    private func trace(_ message: String) {
        lastConnectionEvent = message
        CustomLogger.log("[Treadmill] \(message)")
    }

    private func checkConnection() {
        guard let deadline = attemptDeadline, now >= deadline, paired,
              central.state == .poweredOn, UIApplication.shared.applicationState == .active else { return }
        attemptDeadline = nil
        if let peripheral, peripheral.state == .connected {
            discover(peripheral)
        } else if central.isScanning {
            connection = "Out of range"
            issue = "TM12GY not found. Check power and other Bluetooth connections."
        } else {
            scanKnown()
        }
    }

    func retry() {
        guard engaged, paired, !connected, central.state == .poweredOn else { return }
        issue = nil
        retryDelay = 1
        trace("Manual retry")
        scanKnown()
    }

    private func scanKnown() {
        guard engaged, !connected, identity != nil, central.state == .poweredOn else { return }
        if central.isScanning { central.stopScan() }
        if let old = peripheral {
            peripheral = nil
            old.delegate = nil
            if old.state != .disconnected { central.cancelPeripheralConnection(old) }
        }
        connection = "Searching"
        central.scanForPeripherals(withServices: [ftms])
        attemptDeadline = now + 12
    }
    private var watchdog: Timer?
    private var connectedAt: TimeInterval = 0
    private var lastSample: TimeInterval?
    private var lastSpeed: Double?
    private var resigning: AnyCancellable?
    @Published private(set) var subscriptions = Set<String>()
    var activeFeeds: String { subscriptions.sorted().joined(separator: ", ") }
    private var control: CBCharacteristic?

    private var commands = TreadmillCommandQueue()
    private var sentAt: TimeInterval?
    private var acceptedAt: TimeInterval?
    private var workoutActive = false
    private var warningScheduled = false
    private var lastWarning: TimeInterval?
    private let alertID = "TM12GY.disconnect"
    private var now: TimeInterval { Double(clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)) / 1e9 }
    private var fresh: Bool { lastSample.map { now - $0 < 3 } ?? false }

    func loadPairing() {
        identity = UserDefaults.standard.string(forKey: Self.identityKey).flatMap(UUID.init(uuidString:))
        paired = identity != nil
        connection = paired ? "Disconnected" : "Not paired"
    }

    // Create a central only for a user-requested connection or a checkpointed walk.
    func open() {
        guard !engaged else { return }
        engaged = true
        issue = nil
        retryDelay = 1
        connection = "Connecting"
        resigning = NotificationCenter.default.publisher(for: UIApplication.willResignActiveNotification)
            .sink { [weak self] _ in
                guard let self else { return }
                self.commands.cancelMotionRequests()
                self.pendingCommand = self.commands.pending
            }
        let timer = Timer(timeInterval: 0.5, repeats: true) { [weak self] _ in self?.tick() }
        RunLoop.main.add(timer, forMode: .common)
        watchdog = timer
        if let identity { onIdentity?(TreadmillDevice(id: identity, name: "TM12GY")) }
        central = CBCentralManager(delegate: self, queue: .main, options: [
            CBCentralManagerOptionShowPowerAlertKey: false,
            CBCentralManagerOptionRestoreIdentifierKey: "TM12GY.central"
        ])
    }

    func close() {
        guard engaged else { return }
        engaged = false
        setWorkoutActive(false)
        cancelPairing()
        watchdog?.invalidate()
        watchdog = nil
        resigning = nil
        central.delegate = nil
        if central.state == .poweredOn {
            if let peripheral { central.cancelPeripheralConnection(peripheral) }
        }
        resetLink(reason: "Connection closed")
        central = nil
        haltRequestedAt = nil
        haltDelayed = false
        haltUnconfirmed = false
        issue = nil
        connection = paired ? "Disconnected" : "Not paired"
    }

    private func cancelPairing() {
        candidate = nil
        candidateID = nil
        if central?.state == .poweredOn && central.isScanning { central.stopScan() }
    }

    func confirmPairing(_ id: UUID) {
        guard engaged, !paired, let candidate, candidate.identifier == id, central.state == .poweredOn else { return }
        cancelPairing()
        UserDefaults.standard.set(id.uuidString, forKey: Self.identityKey)
        identity = id
        paired = true
        UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound]) { _, _ in }
        connect(candidate)
    }

    func forget() {
        guard !engaged else { return }
        UserDefaults.standard.removeObject(forKey: Self.identityKey)
        loadPairing()
    }

    func setWorkoutActive(_ active: Bool) {
        workoutActive = active
        if !active { clearWarning() }
        else if !connected { warnIfNeeded() }
    }

    func observeMachine(_ packet: TreadmillPacket, isFTMS: Bool) {
        commands.observeStatus(packet, isFTMS: isFTMS)
        if case .targetSpeed(let value) = packet, commands.observeSpeedTarget(value) {
            issue = "Starting speed changed. Check the treadmill before starting again."
        }
        if pendingCommand != commands.pending { pendingCommand = commands.pending }
    }

    func report(speed: Double, paused: Bool?) {
        guard connected else { return }
        lastSample = now
        lastSpeed = speed
        if speed == 0, paused != nil, haltUnconfirmed {
            haltRequestedAt = nil
            haltUnconfirmed = false
            haltDelayed = false
        }
        if sentAt == nil { clearWarning() }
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
        if command.reducesMotion, !haltUnconfirmed {
            haltUnconfirmed = true
            haltRequestedAt = now
        }
        guard canStop, peripheral?.state == .connected,
              command.reducesMotion || !haltUnconfirmed,
              command.reducesMotion || (fresh && UIApplication.shared.applicationState == .active),
              command != .start || lastSpeed == 0,
              commands.enqueue(command, freshStart: freshStart) else {
            if command.reducesMotion { haltDelayed = true }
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
            onLog?("write", "1826", "2AD9", bytes, nil)
            peripheral.writeValue(bytes, for: control, type: .withResponse)
        }
        pendingCommand = commands.pending
    }

    private func commandTimedOut() {
        if fresh, commands.retireObservedTransition() {
            sentAt = nil
            onLog?("statusConfirmed", "1826", "2ADA", nil, "Procedure reply delayed")
            pump()
        } else {
            recover("Command timed out. Check belt movement and use the remote.")
        }
    }

    private func processResponse() {
        // The watchdog timer may not have run while the process was suspended.
        if let sentAt, now - sentAt >= 4 {
            commandTimedOut()
            return
        }
        guard let result = commands.current?.completedResult else { return }
        let command = commands.pending == .start ? .start : commands.current?.command ?? commands.pending
        commands.complete()
        sentAt = nil
        if result == 1 {
            acceptedAt = now
        } else {
            if haltUnconfirmed { haltDelayed = true }
            issue = "Treadmill rejected command (FTMS \(result)). Check the console."
            if let command { onCommandFailed?(command) }
        }
        pump()
    }

    private func updateReadiness() {
        let subscribed = control != nil && Self.required.isSubset(of: subscriptions)
        let ready = subscribed && fresh
        if canStop != subscribed { canStop = subscribed }
        if isReady != ready {
            if !ready && !fresh { onInterruption?() }
            isReady = ready
            trace(ready ? "Live measurements and controls ready" : "Waiting for fresh treadmill data")
        }
        let state = ready ? "Connected" : fresh ? "Monitoring" : "Waiting for data"
        if connection != state { connection = state }
        if ready { retryDelay = 1 }
    }

    private func tick() {
        guard engaged else { return }
        guard connected else { checkConnection(); return }
        updateReadiness()
        if !fresh { warnIfNeeded() }
        if let sentAt, now - sentAt > 1.5, issue == nil {
            issue = "Delayed response. Check the console."
            warnIfNeeded()
        }
        if let haltRequestedAt, !haltDelayed {
            // A queued halt may still be waiting for control. Never show it as sent.
            let waiting = commands.waiting.contains(where: \.reducesMotion)
            if !fresh || now - haltRequestedAt >= (waiting ? 0.5 : 4) { haltDelayed = true }
        }
        if let sentAt, now - sentAt >= 4 {
            commandTimedOut()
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
        guard workoutActive, !warningScheduled,
              now - (lastWarning ?? -100) > 30 else { return }
        warningScheduled = true
        lastWarning = now
        let content = UNMutableNotificationContent()
        content.title = "Treadmill response delayed"
        content.body = "Check the belt and use the physical remote if needed."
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
        guard central === self.central, engaged else { return }
        let restored = dict[CBCentralManagerRestoredStatePeripheralsKey] as? [CBPeripheral] ?? []
        peripheral = restored.first { $0.identifier == identity }
        peripheral?.delegate = self
    }

    func centralManagerDidUpdateState(_ central: CBCentralManager) {
        guard central === self.central, engaged else { return }
        trace("Bluetooth state \(central.state.rawValue), remembered device \(paired)")
        if central.state == .poweredOn {
            guard !connected else { return }
            if paired { reconnectKnown() }
            else {
                connection = "Searching for TM12GY"
                central.scanForPeripherals(withServices: [ftms])
            }
        } else {
            cancelPairing()
            resetLink(reason: "Bluetooth unavailable")
            connection = central.state == .unauthorized ? "Bluetooth access denied" : "Bluetooth off"
        }
    }

    private func reconnectKnown(delay: TimeInterval = 0) {
        guard engaged, central.state == .poweredOn else { return }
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
        guard central === self.central, engaged else { return }
        if let identity {
            if device.identifier == identity, peripheral == nil, !connected {
                trace("Found remembered TM12GY (\(RSSI) dBm)")
                connect(device)
            }
            return
        }
        let name = advertisementData[CBAdvertisementDataLocalNameKey] as? String ?? device.name
        guard central.isScanning, name == "TM12GY" else { return }
        central.stopScan()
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
        attemptDeadline = now + delay + 10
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
            attemptDeadline = now + 3
        @unknown default: scanKnown()
        }
    }

    func centralManager(_ central: CBCentralManager, didConnect device: CBPeripheral) {
        guard central === self.central, engaged, device === peripheral, device.identifier == identity else {
            central.cancelPeripheralConnection(device)
            return
        }
        discover(device)
    }

    private func discover(_ device: CBPeripheral) {
        guard !connected else { return }
        trace("Link established. Discovering services.")
        connected = true
        attemptDeadline = nil
        connectedAt = now
        connection = "Reading treadmill"
        issue = nil
        let name = device.name.flatMap { $0.isEmpty ? nil : $0 } ?? "TM12GY"
        onIdentity?(TreadmillDevice(id: device.identifier, name: name))
        onLog?("connected", nil, nil, nil, device.identifier.uuidString)
        device.discoverServices(Self.serviceIDs.sorted().map { CBUUID(string: $0) })
    }

    func centralManager(
        _ central: CBCentralManager, didFailToConnect device: CBPeripheral, error: Error?
    ) {
        guard central === self.central, engaged, device === peripheral else { return }
        let reason = error?.localizedDescription ?? "Connection failed"
        issue = reason
        resetLink(reason: reason)
        scheduleReconnect()
    }

    func centralManager(
        _ central: CBCentralManager, didDisconnectPeripheral device: CBPeripheral, error: Error?
    ) {
        guard central === self.central, engaged, device === peripheral else { return }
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
            attemptDeadline = now + 3
            return
        }
        scheduleReconnect()
    }

    private func scheduleReconnect() {
        guard engaged, paired, central.state == .poweredOn else { return }
        let delay = retryDelay
        retryDelay = min(retryDelay * 2, 30)
        reconnectKnown(delay: delay)
    }

    private func resetLink(reason: String) {
        trace(reason)
        let wasConnected = connected
        if haltUnconfirmed { haltDelayed = true }
        attemptDeadline = nil
        peripheral?.delegate = nil
        peripheral = nil
        subscriptions.removeAll()
        control = nil
        lastSample = nil
        lastSpeed = nil
        sentAt = nil
        acceptedAt = nil
        commands = TreadmillCommandQueue()
        pendingCommand = nil
        canStop = false
        isReady = false
        connected = false
        connection = "Reconnecting"
        if wasConnected && engaged {
            onLog?("disconnected", nil, nil, nil, reason)
            onInterruption?()
            warnIfNeeded()
        }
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
            if Self.subscribes(service: serviceID, properties: properties) {
                if characteristic.isNotifying {
                    subscriptionChanged(characteristic, error: nil)
                } else {
                    onLog?("subscribe", serviceID, id, nil, nil)
                    device.setNotifyValue(true, for: characteristic)
                }
            }
            if properties.contains(.read), serviceID == "180A" || serviceID == "1826" {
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
        if active { subscriptions.insert(id) }
        else { subscriptions.remove(id) }
        guard service.uuid == ftms, Self.required.contains(id) else { return }
        guard active else {
            recover("Lost treadmill subscription \(id).")
            return
        }
        updateReadiness()
    }

    func peripheral(_ device: CBPeripheral, didWriteValueFor characteristic: CBCharacteristic, error: Error?) {
        guard device === peripheral else { return }
        onLog?("writeResult", characteristic.service?.uuid.uuidString, characteristic.uuid.uuidString,
               nil, error?.localizedDescription ?? "ok")
        guard connected, characteristic === control else { return }
        if let error {
            recover("Treadmill command delivery failed. \(error.localizedDescription)")
            return
        }
        commands.acknowledge()
        processResponse()
    }

    func peripheral(_ device: CBPeripheral, didUpdateValueFor characteristic: CBCharacteristic, error: Error?) {
        guard device === peripheral, let service = characteristic.service?.uuid.uuidString else { return }
        let id = characteristic.uuid.uuidString
        guard let data = characteristic.value, error == nil else {
            onLog?("readError", service, id, nil, error?.localizedDescription)
            return
        }
        onLog?("received", service, id, data, nil)
        // Capture even a final callback during teardown. Only a live link
        // (including restored notifications before rediscovery) can change state.
        guard device.state == .connected, connected || device.delegate === self else { return }
        if service == "1826" {
            if id == "2AD9", characteristic === control {
                commands.indicate(data)
                processResponse()
            } else if id == "2ADA", data.first == 0xff {
                // FTMS Control Permission Lost. Never reissue pending motion.
                recover("Treadmill control lost. Use the physical remote.")
            }
        }
        onPacket?(service, id, data)
    }
}
