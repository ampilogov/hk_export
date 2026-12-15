import Foundation
import SwiftProtobuf
import zlib

/// Persist the observations alongside the walk for recovery and delayed effort entry.
struct TreadmillDevice: Codable, Equatable {
    let id: UUID
    var name: String
    var manufacturer, model, serial, firmware, hardware, software: String?

    mutating func observe(_ characteristic: String, bytes: Data) {
        guard let value = String(data: bytes, encoding: .utf8)?
            .trimmingCharacters(in: .whitespacesAndNewlines.union(.controlCharacters)),
              !value.isEmpty else { return }
        switch characteristic {
        case "2A29": manufacturer = value
        case "2A24": model = value
        case "2A25": serial = value
        case "2A26": firmware = value
        case "2A27": hardware = value
        case "2A28": software = value
        default: break
        }
    }

    var protobuf: TMDevice {
        var result = TMDevice()
        result.peripheralUuid = id.uuidString
        result.name = name
        if let manufacturer { result.manufacturer = manufacturer }
        if let model { result.model = model }
        if let serial { result.serial = serial }
        if let firmware { result.firmware = firmware }
        if let hardware { result.hardware = hardware }
        if let software { result.software = software }
        return result
    }
}

/// One app-scoped recorder. The writer and publisher have separate serial queues
/// so a lengthy recovery or an unavailable upload database cannot stall capture.
final class TreadmillRecorder {
    static let recordingsURL = URL.documentsDirectory.appending(path: "Treadmill/Recordings", directoryHint: .isDirectory)
    // Only user-started sessions can enter the recovery pipeline.
    static let sessionsURL = URL.applicationSupportDirectory.appending(path: "Treadmill/Sessions", directoryHint: .isDirectory)
    private static let workingURL = sessionsURL.appending(path: "Working", directoryHint: .isDirectory)

    private let working: URL
    private let recordings: URL
    private let enqueue: (URL) throws -> Void
    private let onError: (String) -> Void
    private let retryDelay: TimeInterval
    private let writer = DispatchQueue(label: "Treadmill.writer", qos: .userInitiated)
    private let publisher = DispatchQueue(label: "Treadmill.publisher", qos: .utility)
    private var active: (url: URL, file: FileHandle)?
    // FIFO ordering keeps the captured identity with its events during asynchronous rotation.
    private var device: TreadmillDevice?
    private var writtenDevice: TreadmillDevice?

    func identify(_ value: TreadmillDevice?) {
        writer.async {
            if self.device?.id != value?.id { self.closeActive() }
            self.device = value
        }
    }

    // Retain the short start sequence in memory until belt movement is confirmed.
    // Cancelled connections and failed starts never publish a file.
    private var startup: [TMEvent]?

    func prepareStart() {
        writer.async { self.startup = [] }
    }

    func confirmStart() {
        writer.async {
            let events = self.startup ?? []
            self.startup = nil
            for event in events { self.append(event) }
        }
    }

    private var lastSync: UInt64 = 0
    private var lastWriteFailure: Date?

    convenience init(onError: @escaping (String) -> Void = { _ in }) {
        self.init(working: Self.workingURL, recordings: Self.recordingsURL, enqueue: { url in
            if try ImmediateUploadService.shared.enqueueIfSelected(fileURL: url) {
                ImmediateUploadService.shared.resume()
            }
        }, onError: onError)
        // Make the folder selectable before the first recording.
        do { try FileManager.default.createDirectory(at: recordings, withIntermediateDirectories: true) }
        catch { report(error) }
    }

    init(
        working: URL, recordings: URL,
        enqueue: @escaping (URL) throws -> Void, retryDelay: TimeInterval = 30,
        onError: @escaping (String) -> Void = { _ in }
    ) {
        self.working = working
        self.recordings = recordings
        self.enqueue = enqueue
        self.retryDelay = retryDelay
        self.onError = onError
        writer.async { self.recover() }
    }

    func recordAction(_ command: TreadmillCommand, workoutID: UUID) {
        let action: TMEvent.OneOf_Action
        switch command {
        case .start: action = .motion(.startOrResume)
        case .pause: action = .motion(.pause)
        case .stop: action = .motion(.stop)
        case .speed(let speed): action = .speedKmh(speed)
        case .incline(let grade): action = .inclinePercent(grade)
        }
        record("action", workoutID: workoutID, action: action)
    }

    func recordEffort(_ effort: Int, workoutID: UUID) {
        guard let value = Int32(exactly: effort) else { return }
        record("action", workoutID: workoutID, action: .effort(value))
    }

    func record(
        _ kind: String, workoutID: UUID, service: String? = nil,
        characteristic: String? = nil, data: Data? = nil, detail: String? = nil,
        action: TMEvent.OneOf_Action? = nil
    ) {
        var event = TMEvent()
        event.unixMicroseconds = Int64((Date().timeIntervalSince1970 * 1_000_000).rounded())
        event.monotonicNanoseconds = clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW)
        event.kind = kind
        event.action = action
        event.workoutID = workoutID.uuidString
        if let service { event.service = service }
        if let characteristic { event.characteristic = characteristic }
        if let data { event.data = data }
        if let detail { event.detail = detail }
        writer.async { [event] in
            if self.startup != nil { self.startup?.append(event) }
            else { self.append(event) }
        }
    }

    func finalize() {
        writer.async { self.startup = nil; self.closeActive() }
    }

    /// Push pending events to disk when entering the background. Finalization
    /// and network requests never run on this queue.
    func flush() {
        writer.sync {
            do { try active?.file.synchronize() } catch { report(error) }
        }
    }

    func waitForPublication() {
        flush()
        publisher.sync {}
    }

    private func recover() {
        do {
            try FileManager.default.createDirectory(at: working, withIntermediateDirectories: true)
            let urls = try FileManager.default.contentsOfDirectory(at: working, includingPropertiesForKeys: nil)
            for url in urls where url.pathExtension == "partial" {
                guard UUID(uuidString: url.deletingPathExtension().lastPathComponent) != nil else { continue }
                publisher.async { self.publish(url) }
            }
        } catch { report(error) }
    }

    private func open() throws -> FileHandle {
        if let active { return active.file }
        try FileManager.default.createDirectory(at: working, withIntermediateDirectories: true)
        let url = working.appendingPathComponent(UUID().uuidString + ".partial")
        try Data().write(to: url, options: [.withoutOverwriting, .completeFileProtectionUntilFirstUserAuthentication])
        let file = try FileHandle(forWritingTo: url)
        active = (url, file)
        lastSync = 0
        return file
    }

    private func append(_ event: TMEvent) {
        do {
            // Singular protobuf message fragments merge on read. Write the snapshot at
            // every file boundary and when Device Information arrives after connection.
            let frame = try TreadmillJournal.frame(event, device: device != writtenDevice ? device : nil)
            let file = try open()
            try file.write(contentsOf: frame)
            writtenDevice = device
            if lastSync == 0 || event.monotonicNanoseconds >= lastSync + 1_000_000_000 {
                try file.synchronize()
                lastSync = event.monotonicNanoseconds
            }
            lastWriteFailure = nil
        } catch {
            // Never append after a short write. The next callback opens a new
            // journal, preserving every complete frame before the error.
            closeActive()
            if lastWriteFailure.map({ Date().timeIntervalSince($0) > 30 }) ?? true {
                report(error)
                lastWriteFailure = Date()
            }
        }
    }

    private func closeActive() {
        guard let active else { return }
        self.active = nil
        writtenDevice = nil
        do { try active.file.synchronize() } catch { report(error) }
        do { try active.file.close() } catch { report(error) }
        publisher.async { self.publish(active.url) }
    }

    private func publish(_ journal: URL, attempt: Int = 0) {
        let id = journal.deletingPathExtension().lastPathComponent
        let final = recordings.appendingPathComponent(id + ".pb.gz")
        let staged = working.appendingPathComponent(id + ".gz")
        let fm = FileManager.default
        do {
            try fm.createDirectory(at: recordings, withIntermediateDirectories: true)
            defer { try? fm.removeItem(at: staged) }
            let result = try TreadmillJournal.compress(journal, to: staged, id: id)
            if result.damaged {
                // Preserve the exact original outside the upload tree, including
                // any damaged bytes. A retry may have already made this link.
                let original = journal.appendingPathExtension("damaged")
                if !fm.fileExists(atPath: original.path) {
                    try fm.linkItem(at: journal, to: original)
                    report(TreadmillJournal.Failure.damaged)
                }
            }
            guard result.count > 0 else {
                try fm.removeItem(at: journal)
                return
            }
            if fm.fileExists(atPath: final.path) {
                // Files can be edited in Documents. Never retire the private
                // journal based solely on an existing public file's name.
                guard try final.resourceValues(forKeys: [.isRegularFileKey]).isRegularFile == true,
                      fm.contentsEqual(atPath: final.path, andPath: staged.path) else {
                    let replacement = working.appendingPathComponent(UUID().uuidString + ".partial")
                    try fm.moveItem(at: journal, to: replacement)
                    report(TreadmillJournal.Failure.conflict)
                    publisher.async { self.publish(replacement) }
                    return
                }
            } else {
                try fm.setAttributes(
                    [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
                    ofItemAtPath: staged.path
                )
                let file = try FileHandle(forWritingTo: staged)
                try file.synchronize()
                try file.close()
                try fm.moveItem(at: staged, to: final)
            }
            // Retire the journal once publication and any requested queue write succeed.
            try enqueue(final)
            try fm.removeItem(at: journal)
        } catch {
            // If storage or SQLite was temporarily unavailable, retry even if
            // the user never relaunches the app. Upload transport has its own retry.
            if attempt == 0 { report(error) }
            let delay = min(900, retryDelay * Double(1 << min(attempt, 6)))
            publisher.asyncAfter(deadline: .now() + delay) { [weak self] in
                guard fm.fileExists(atPath: journal.path) else { return }
                self?.publish(journal, attempt: attempt + 1)
            }
        }
    }

    private func report(_ error: Error) {
        let message = "Treadmill recording: \(error.localizedDescription)"
        CustomLogger.log("[Treadmill] \(message)")
        DispatchQueue.main.async { [onError] in onError(message) }
    }
}

/// The private journal adds a marker, length and CRC32 (both little-endian) to each
/// single-event Recording. Protobuf repeated fields concatenate, so removing
/// this framing and prepending the header yields one ordinary Recording.
private enum TreadmillJournal {
    private static let marker = Data("TMJ1".utf8)
    private static let limit = 1_048_576
    enum Failure: LocalizedError {
        case damaged, gzip, oversized, conflict

        var errorDescription: String? {
            switch self {
            case .damaged: return "Some telemetry was incomplete or corrupt. Recovered intact events."
            case .gzip: return "Compression failed. Will retry automatically."
            case .conflict: return "A recording file changed. Recovering the original under a new name."
            case .oversized: return "The incoming event exceeds the journal limit."
            }
        }
    }

    static func frame(_ event: TMEvent, device: TreadmillDevice?) throws -> Data {
        var fragment = TMRecording()
        fragment.events = [event]
        if let device { fragment.device = device.protobuf }
        let bytes = try fragment.serializedData()
        guard bytes.count <= limit else { throw Failure.oversized }
        var length = UInt32(bytes.count).littleEndian
        var crc = checksum(bytes).littleEndian
        var frame = marker
        withUnsafeBytes(of: &length) { frame.append(contentsOf: $0) }
        withUnsafeBytes(of: &crc) { frame.append(contentsOf: $0) }
        frame.append(bytes)
        return frame
    }

    private static func checksum(_ data: Data) -> UInt32 {
        data.withUnsafeBytes { buffer in
            UInt32(crc32(0, buffer.bindMemory(to: Bytef.self).baseAddress, uInt(buffer.count)))
        }
    }

    static func compress(_ input: URL, to output: URL, id: String) throws -> (count: Int, damaged: Bool) {
        // The writer has closed this private file. Map it read-only so a
        // corrupted length can be recovered without loading a long walk into RAM.
        let source = try Data(contentsOf: input, options: .alwaysMapped)
        guard let gzip = gzopen(output.path, "wb") else { throw Failure.gzip }
        var closed = false
        defer { if !closed { gzclose(gzip) } }

        func write(_ data: Data) throws {
            let count = data.withUnsafeBytes { gzwrite(gzip, $0.baseAddress, UInt32($0.count)) }
            guard count == data.count else { throw Failure.gzip }
        }

        var header = TMRecording()
        header.version = 1
        header.recordingID = id
        try write(header.serializedData())
        var count = 0
        var damaged = false
        var offset = 0
        while offset < source.count {
            guard let start = source.range(of: marker, in: offset..<source.count)?.lowerBound,
                  source.count - start >= 12 else { damaged = true; break }
            if start != offset { damaged = true }
            let length = source.withUnsafeBytes {
                Int(UInt32(littleEndian: $0.loadUnaligned(fromByteOffset: start + 4, as: UInt32.self)))
            }
            let crc = source.withUnsafeBytes {
                UInt32(littleEndian: $0.loadUnaligned(fromByteOffset: start + 8, as: UInt32.self))
            }
            let payload = (start + 12)..<(start + 12 + length)
            guard (1...limit).contains(length), payload.upperBound <= source.count,
                  checksum(source[payload]) == crc else {
                damaged = true
                offset = start + 1
                continue
            }
            try write(source[payload])
            offset = payload.upperBound
            count += 1
        }
        let result = gzclose(gzip)
        closed = true
        guard result == Z_OK else { throw Failure.gzip }
        return (count, damaged)
    }
}
