import Foundation

/// Collection of timestamped sensor events.
final class SensorBag {
    let id = UUID()
    private var events: [SensorEvent] = []
    private let queue = DispatchQueue(label: "SensorBag.queue")

    func addEvent(_ event: SensorEvent) {
        //        print("New event: \(event)")
        queue.sync { events.append(event) }
    }

    var snapshot: [SensorEvent] { queue.sync { events } }

    var isEmpty: Bool { queue.sync { events.isEmpty } }

    func reset() {
        queue.sync { events.removeAll() }
    }
}

extension SensorBag {
    /// Saves collected sensor data into a binary file.
    func saveBinary(to fileURL: URL) throws {
        let data = _serializeV1(snapshot)
        try data.write(to: fileURL, options: .atomic)
    }

    func _serializeV1(_ events: [SensorEvent]) -> Data {
        var data = Data()

        func _append<T>(_ value: T) {
            var v = value
            withUnsafeBytes(of: &v) { data.append(contentsOf: $0) }
        }

        func appendDouble(_ value: Double) {
            _append(value)
        }

        func appendInt16(_ value: Int16) {
            _append(value)
        }

        func appendInt32(_ value: Int32) {
            _append(value)
        }

        func appendUInt32(_ value: UInt32) {
            _append(value)
        }

        func appendUInt64(_ value: UInt64) {
            _append(value)
        }

        appendUInt32(1) // version
        appendUInt32(UInt32(events.count))
        for event in events {
            appendDouble(event.timestamp.timeIntervalSince1970)
            switch event.data {
            case .hrSamples(let sample):
                appendUInt32(1)
                appendUInt32(UInt32(sample.samples.count))
                for s in sample.samples {
                    appendInt32(Int32(s.value))
                    appendUInt32(UInt32(s.rrIntervals.count))
                    for r in s.rrIntervals { appendDouble(r) }
                }
            case .ecgSamples(let sample):
                appendUInt32(2)
                appendUInt32(UInt32(sample.samples.count))
                appendUInt64(sample.samples.first?.timestamp ?? UInt64.max)
                appendUInt64(sample.samples.last?.timestamp ?? UInt64.max)
                for s in sample.samples {
                    appendInt16(s.voltage)
                }
            case .accSamples(let sample):
                appendUInt32(3)
                appendUInt32(UInt32(sample.samples.count))
                appendUInt64(sample.samples.first?.timestamp ?? UInt64.max)
                appendUInt64(sample.samples.last?.timestamp ?? UInt64.max)
                for s in sample.samples {
                    appendInt16(s.x)
                    appendInt16(s.y)
                    appendInt16(s.z)
                }
            case .battery(let sample):
                appendUInt32(4)
                appendInt32(Int32(sample.level))
            case .hrvStage(let stage):
                appendUInt32(5)
                let raw = stage.rawValue
                appendUInt32(UInt32(raw.utf8.count))
                data.append(raw.data(using: .utf8) ?? Data())
            case .location(let loc):
                appendUInt32(6)
                appendDouble(loc.latitude)
                appendDouble(loc.longitude)
                appendDouble(loc.altitude)
                appendDouble(loc.horizontalAccuracy)
                appendDouble(loc.verticalAccuracy)
            case .custom(let message):
                appendUInt32(7)
                appendUInt32(UInt32(message.utf8.count))
                data.append(message.data(using: .utf8) ?? Data())
            }
        }

        return data
    }

    func _serializeV0(_ events: [SensorEvent]) -> Data {
        var data = Data()

        func _append<T>(_ value: T) {
            var v = value
            withUnsafeBytes(of: &v) { data.append(contentsOf: $0) }
        }

        func appendDouble(_ value: Double) {
            _append(value)
        }

        func appendInt16(_ value: Int16) {
            _append(value)
        }

        func appendInt32(_ value: Int32) {
            _append(value)
        }

        func appendUInt32(_ value: UInt32) {
            _append(value)
        }

        func appendUInt64(_ value: UInt64) {
            _append(value)
        }

        appendUInt32(0) // version
        appendUInt32(UInt32(events.count))
        for event in events {
            appendDouble(event.timestamp.timeIntervalSince1970)
            switch event.data {
            case .hrSamples(let sample):
                appendUInt32(1)
                appendUInt32(UInt32(sample.samples.count))
                for s in sample.samples {
                    appendInt32(Int32(s.value))
                    appendUInt32(UInt32(s.rrIntervals.count))
                    for r in s.rrIntervals { appendDouble(r) }
                }
            case .ecgSamples(let sample):
                appendUInt32(2)
                appendUInt32(UInt32(sample.samples.count))
                for s in sample.samples {
                    appendUInt64(s.timestamp)
                    appendInt32(Int32(s.voltage))
                }
            case .accSamples(let sample):
                appendUInt32(3)
                appendUInt32(UInt32(sample.samples.count))
                for s in sample.samples {
                    appendUInt64(s.timestamp)
                    appendInt32(Int32(s.x))
                    appendInt32(Int32(s.y))
                    appendInt32(Int32(s.z))
                }
            case .battery(let sample):
                appendUInt32(4)
                appendInt32(Int32(sample.level))
            case .hrvStage(let stage):
                appendUInt32(5)
                let raw = stage.rawValue
                appendUInt32(UInt32(raw.utf8.count))
                data.append(raw.data(using: .utf8) ?? Data())
            case .location(let loc):
                appendUInt32(6)
                appendDouble(loc.latitude)
                appendDouble(loc.longitude)
                appendDouble(loc.altitude)
                appendDouble(loc.horizontalAccuracy)
                appendDouble(loc.verticalAccuracy)
            case .custom(let message):
                appendUInt32(7)
                appendUInt32(UInt32(message.utf8.count))
                data.append(message.data(using: .utf8) ?? Data())
            }
        }

        return data
    }
}

/// One writer for the continuous stream and its in-place annotations.
final class SensorBagRecorder {
    private let stateLock = NSLock()
    private var bag = SensorBag()
    private var measurement: OrthostaticMeasurement?

    func reset() {
        stateLock.lock()
        defer { stateLock.unlock() }
        bag = SensorBag()
        measurement = nil
    }

    /// The lock keeps appends ordered with bag swaps at file boundaries.
    func record(_ event: SensorEvent) {
        stateLock.lock()
        defer { stateLock.unlock() }
        bag.addEvent(event)
        if case .hrSamples(let samples) = event.data {
            measurement?.append(samples, receivedAt: event.timestamp)
        }
    }

    /// Rotate only the file. A test may span any number of rotations.
    func takeAndReset() -> SensorBag {
        stateLock.lock()
        defer { stateLock.unlock() }
        let current = bag
        bag = SensorBag()
        return current
    }

    /// A stable bag identity for asynchronous checkpointing, even if a file
    /// rotation occurs between handing it off and taking its snapshot.
    func currentBag() -> SensorBag {
        stateLock.lock()
        defer { stateLock.unlock() }
        return bag
    }

    func snapshot() -> [SensorEvent] {
        stateLock.lock()
        defer { stateLock.unlock() }
        return bag.snapshot
    }

    /// The caller serializes this whole transition with Bluetooth ingestion.
    /// The undo countdown stays in continuous capture. Once warmup begins,
    /// keep the entire attempt in one bag, including a possible cancellation.
    func transition(
        to stage: HRVStage, at date: Date, location: LocationSample? = nil
    ) -> (closed: SensorBag?, metrics: [HRVStage: StageMetrics]?) {
        var closed = stage == .preLaying ? takeAndReset() : nil
        let metrics = markHRVProtocolStage(stage, at: date, location: location)
        if stage == .done || stage == .cancelled { closed = takeAndReset() }
        return (closed, metrics)
    }

    @discardableResult
    func markHRVProtocolStage(
        _ stage: HRVStage, at timestamp: Date, location: LocationSample? = nil
    ) -> [HRVStage: StageMetrics]? {
        stateLock.lock()
        defer { stateLock.unlock() }
        if stage == .preLaying {
            guard measurement == nil else { return nil }
            measurement = OrthostaticMeasurement()
        }
        guard measurement != nil else { return nil }
        bag.addEvent(SensorEvent(timestamp: timestamp, data: .hrvStage(stage)))
        switch stage {
        case .done:
            if let location {
                bag.addEvent(SensorEvent(timestamp: timestamp, data: .location(location)))
            }
            defer { measurement = nil }
            return measurement?.metrics
        case .cancelled:
            measurement = nil
        default:
            measurement?.mark(stage, at: timestamp)
        }
        return nil
    }

    func markCustomEvent(_ message: String, at timestamp: Date = Date()) {
        record(SensorEvent(timestamp: timestamp, data: .custom(message)))
    }
}
