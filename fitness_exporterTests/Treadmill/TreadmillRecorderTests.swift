import XCTest
import zlib
@testable import fitness_exporter

final class TreadmillRecorderTests: XCTestCase {
    private var root: URL!
    private let walkID = UUID()
    private var working: URL { root.appendingPathComponent("Working") }
    private var recordings: URL { root.appendingPathComponent("Recordings") }

    override func setUpWithError() throws {
        root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
    }

    override func tearDownWithError() throws {
        try FileManager.default.removeItem(at: root)
    }

    private func isolatedDefaults() throws -> UserDefaults {
        let suite = UUID().uuidString
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suite))
        addTeardownBlock { defaults.removePersistentDomain(forName: suite) }
        return defaults
    }

    func test_uploadFolders_areManualAndRemovableAcrossLaunches() throws {
        let defaults = try isolatedDefaults()
        let store = UploadDirectoriesStore(defaults: defaults)
        XCTAssertTrue(store.dirs.isEmpty)
        for name in ["continuous", "orthostatic", "Treadmill/Recordings"] {
            let url = root.appendingPathComponent(name)
            try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
            store.add(url: url)
            store.add(url: url)
            let restored = UploadDirectoriesStore(defaults: defaults)
            XCTAssertEqual(restored.dirs.count, 1)
            let selected = try XCTUnwrap(restored.dirs.directory(at: url))
            store.remove(selected)
            XCTAssertTrue(try UploadDirectoriesStore.loadPersisted(defaults: defaults).isEmpty)
            XCTAssertTrue(FileManager.default.fileExists(atPath: url.path))
            let queued = try ImmediateUploadService.shared.enqueueIfSelected(
                fileURL: url.appendingPathComponent("test.bin"), defaults: defaults)
            XCTAssertFalse(queued)
        }
    }

    func test_brokenPreferences_blockWritesUntilExplicitReset() throws {
        let defaults = try isolatedDefaults()
        let store = UploadDirectoriesStore(defaults: defaults)
        let broken = Data([0xff])
        defaults.set(broken, forKey: "UploadDirectories")
        store.add(url: root)
        XCTAssertNotNil(store.loadError)
        XCTAssertThrowsError(try UploadDirectoriesStore.loadPersisted(defaults: defaults))
        XCTAssertThrowsError(try ImmediateUploadService.shared.enqueueIfSelected(
            fileURL: root.appendingPathComponent("test.bin"), defaults: defaults))
        store.reload()
        XCTAssertEqual(defaults.data(forKey: "UploadDirectories"), broken)
        let folder = UploadDirectory(id: UUID(), name: "Test", bookmark: try root.bookmarkData())
        defaults.set(try JSONEncoder().encode([folder, folder]), forKey: "UploadDirectories")
        XCTAssertThrowsError(try UploadDirectoriesStore.loadPersisted(defaults: defaults))
        store.resetUnreadableList()
        XCTAssertNil(store.loadError)
        XCTAssertTrue(try UploadDirectoriesStore.loadPersisted(defaults: defaults).isEmpty)
    }

    func test_removedQueueEntry_doesNotDelayAnotherFolderOrDeleteFiles() throws {
        let queue = try ImmediateUploadQueue(documentsURL: root, databaseURL: root.appendingPathComponent("queue"))
        for folder in [working, recordings] {
            try FileManager.default.createDirectory(at: folder, withIntermediateDirectories: true)
            let file = folder.appendingPathComponent("data.bin")
            try Data([1]).write(to: file)
            try queue.enqueue(fileURL: file)
        }
        let dir = UploadDirectory(id: UUID(), name: "Example", bookmark: try recordings.bookmarkData())
        let next = try XCTUnwrap(queue.nextSelected(in: [dir]))
        XCTAssertEqual(next.2, dir)
        XCTAssertNil(try queue.nextSelected(in: []))
        XCTAssertTrue(try queue.allRecords().isEmpty)
        for folder in [working, recordings] {
            XCTAssertEqual(try UploadHelper.inventory(in: folder).summary.pendingCount, 1)
        }
    }

    func test_inventory_acceptsAnyPublishedFormatAndIgnoresPrivateWork() throws {
        let fm = FileManager.default
        for folder in [recordings, working] {
            try fm.createDirectory(at: folder, withIntermediateDirectories: true)
        }
        try Data([1]).write(to: working.appendingPathComponent("open.partial"))
        try Data().write(to: recordings.appendingPathComponent(".DS_Store"))
        try fm.createDirectory(at: recordings.appendingPathComponent("nested"), withIntermediateDirectories: true)
        let published = ["future-format", "new-name.pb.gz", "walk.bin"]
        for name in published {
            try Data([2]).write(to: recordings.appendingPathComponent(name))
        }
        let dir = UploadDirectory(id: UUID(), name: "Example", bookmark: try recordings.bookmarkData())
        let store = [dir]
        XCTAssertEqual(store.directory(at: recordings), dir)
        XCTAssertNil(store.directory(at: working))
        XCTAssertEqual(try UploadHelper.listFiles(in: recordings).map(\.lastPathComponent), published)
        XCTAssertEqual(try UploadHelper.inventory(in: recordings).summary.pendingCount, published.count)
    }

    func test_startup_cancellationPublishesNothing_andConfirmedStartRetainsCommand() throws {
        var files: [URL] = []
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { files.append($0) })
        recorder.prepareStart()
        recorder.recordAction(.start, workoutID: UUID())
        recorder.finalize()
        recorder.waitForPublication()
        XCTAssertTrue(files.isEmpty)
        XCTAssertTrue(try FileManager.default.contentsOfDirectory(atPath: working.path).isEmpty)

        recorder.prepareStart()
        recorder.recordAction(.start, workoutID: walkID)
        recorder.record("received", workoutID: walkID, data: Data([1]))
        recorder.confirmStart()
        recorder.record("workoutFinished", workoutID: walkID)
        recorder.finalize()
        recorder.waitForPublication()
        XCTAssertEqual(files.count, 1)
        let events = try decode(XCTUnwrap(files.first)).events
        XCTAssertEqual(events.map(\.kind), ["action", "received", "workoutFinished"])
        XCTAssertTrue(events.allSatisfy { $0.workoutID == walkID.uuidString })
    }

    func test_workout_preservesAllFeedsIncludingDuplicatesAndMalformedPackets() throws {
        var files: [URL] = []
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { files.append($0) })
        let packets: [(String, String, Data)] = [
            ("1826", "2ACD", Data([1,32,165,1,0])),
            ("FFF0", "FFF1", Data([2,81,0,81,3])),
            ("FFF0", "FFF1", Data([2,81,0,81,3])),
            ("FFF0", "FFF1", Data([2,81,3,0xff])),
            ("1826", "2AD3", Data([0,1])),
            ("1826", "2ADA", Data([4])),
            ("1826", "2AD9", Data([128,7,1]))
        ]
        recorder.prepareStart()
        for (service, id, bytes) in packets {
            recorder.record("received", workoutID: walkID, service: service, characteristic: id, data: bytes)
        }
        recorder.confirmStart()
        recorder.finalize()
        recorder.waitForPublication()
        let events = try decode(XCTUnwrap(files.first)).events
        XCTAssertEqual(events.map(\.data), packets.map { $0.2 })
        XCTAssertEqual(events.map(\.characteristic), packets.map { $0.1 })
        XCTAssertEqual(events.map(\.service), packets.map { $0.0 })
    }

    func test_recording_preservesRawPacketsIntentAndOrderAcrossBoundaries() throws {
        var completed: [URL] = []
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { completed.append($0) })
        let id = UUID()
        let bytes = Data([0, 0xff, 1])
        recorder.recordAction(.incline(0), workoutID: id)
        recorder.record("write", workoutID: id, service: "1826", characteristic: "2AD9", data: bytes)
        for _ in 0..<2 {
            recorder.record("received", workoutID: id, service: "1826", characteristic: "2ACD", data: bytes)
        }
        recorder.waitForPublication()
        XCTAssertTrue(completed.isEmpty)
        XCTAssertFalse(FileManager.default.fileExists(atPath: recordings.path))

        recorder.finalize()
        recorder.finalize()
        recorder.record("disconnected", workoutID: walkID, data: Data())
        recorder.finalize()
        recorder.waitForPublication()

        XCTAssertEqual(completed.count, 2)
        let file = try XCTUnwrap(completed.first)
        XCTAssertEqual(file.deletingLastPathComponent().path, recordings.path)
        let recording = try decode(file)
        XCTAssertEqual(recording.version, 1)
        XCTAssertEqual(file.lastPathComponent, recording.recordingID + ".pb.gz")
        let events = recording.events
        XCTAssertEqual(events.map(\.kind), ["action", "write", "received", "received"])
        XCTAssertEqual(events.first?.action, .inclinePercent(0))
        XCTAssertEqual(events.first?.hasData, false)
        XCTAssertEqual(events.dropFirst().map(\.data), [bytes, bytes, bytes])
        XCTAssertEqual(events.last?.characteristic, "2ACD")
        XCTAssertEqual(events.last?.service, "1826")
        XCTAssertTrue(events.allSatisfy { $0.workoutID == id.uuidString && $0.unixMicroseconds > 0 })
        XCTAssertEqual(events.map(\.monotonicNanoseconds), events.map(\.monotonicNanoseconds).sorted())
        let next = try decode(XCTUnwrap(completed.last))
        XCTAssertNotEqual(next.recordingID, recording.recordingID)
        XCTAssertEqual(next.events.first?.hasData, true)
        XCTAssertEqual(next.events.first?.workoutID, walkID.uuidString)
        XCTAssertTrue(try FileManager.default.contentsOfDirectory(atPath: working.path).isEmpty)
    }

    func test_relaunch_recoversCompleteFramesBeforeTornWriteAndResumes() throws {
        do {
            let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { _ in XCTFail() })
            recorder.record("before", workoutID: walkID)
            recorder.record("torn", workoutID: walkID)
            recorder.flush()
        }
        let journal = try pendingJournal()
        var partial = try Data(contentsOf: journal)
        partial.removeLast()
        try partial.write(to: journal)

        var completed: [URL] = []
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { completed.append($0) })
        recorder.record("after", workoutID: walkID)
        recorder.finalize()
        recorder.waitForPublication()
        XCTAssertEqual(try completed.map { try decode($0).events.map(\.kind) }, [["before"], ["after"]])
        XCTAssertFalse(FileManager.default.fileExists(atPath: journal.path))
    }

    func test_recovery_skipsBadCRCWithoutDiscardingNextRecord() throws {
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { _ in XCTFail() })
        recorder.record("damaged", workoutID: walkID)
        recorder.record("intact", workoutID: walkID)
        recorder.flush()
        let journal = try pendingJournal()
        var bytes = try Data(contentsOf: journal)
        bytes[8] ^= 1
        try bytes.write(to: journal)

        var completed: [URL] = []
        TreadmillRecorder(working: working, recordings: recordings, enqueue: { completed.append($0) })
            .waitForPublication()
        XCTAssertEqual(try decode(XCTUnwrap(completed.first)).events.map(\.kind), ["intact"])
    }

    func test_recovery_resynchronizesAfterCorruptLengthAndKeepsOriginal() throws {
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { _ in XCTFail() })
        recorder.record("first", workoutID: walkID)
        recorder.flush()
        let journal = try pendingJournal()
        let offset = try Data(contentsOf: journal).count
        recorder.record("damaged", workoutID: walkID)
        recorder.record("intact", workoutID: walkID)
        recorder.flush()
        var bytes = try Data(contentsOf: journal)
        bytes[offset + 7] = 0xff
        try bytes.write(to: journal)
        var completed: [URL] = []
        TreadmillRecorder(working: working, recordings: recordings, enqueue: { completed.append($0) })
            .waitForPublication()
        XCTAssertEqual(try decode(XCTUnwrap(completed.first)).events.map(\.kind), ["first", "intact"])
        XCTAssertEqual(try Data(contentsOf: journal.appendingPathExtension("damaged")), bytes)
    }

    func test_queueFailure_retriesSameSealedFileOnLaunch() throws {
        var original: URL?
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: {
            original = $0
            throw CocoaError(.fileWriteOutOfSpace)
        })
        recorder.record("action", workoutID: walkID)
        recorder.finalize()
        recorder.waitForPublication()
        let file = try XCTUnwrap(original)
        let before = try Data(contentsOf: file)
        _ = try pendingJournal()
        var retries: [URL] = []
        for _ in 0..<2 {
            TreadmillRecorder(working: working, recordings: recordings, enqueue: { retries.append($0) })
                .waitForPublication()
        }
        XCTAssertEqual(retries, [file])
        XCTAssertEqual(try Data(contentsOf: file), before)
        XCTAssertTrue(try FileManager.default.contentsOfDirectory(atPath: working.path).isEmpty)
    }

    func test_queueFailure_recoversWithoutRestartOrAdditionalEvents() throws {
        var attempted: [URL] = []
        let retried = expectation(description: "Retried durable handoff")
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { file in
            attempted.append(file)
            if attempted.count == 1 { throw CocoaError(.fileWriteOutOfSpace) }
            retried.fulfill()
        }, retryDelay: 0.02)
        recorder.record("connected", workoutID: walkID)
        recorder.finalize()
        wait(for: [retried], timeout: 3)
        recorder.waitForPublication()
        XCTAssertEqual(attempted.count, 2)
        XCTAssertEqual(attempted.first, attempted.last)
        XCTAssertTrue(try FileManager.default.contentsOfDirectory(atPath: working.path).isEmpty)
    }

    func test_recovery_keepsOriginalTelemetryWhenVisibleFileWasReplaced() throws {
        var published: URL?
        do {
            let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { file in
                published = file
                throw CocoaError(.fileWriteOutOfSpace)
            })
            recorder.record("received", workoutID: walkID, service: "1826", characteristic: "2ACD", data: Data([1, 32, 8, 0, 0]))
            recorder.finalize()
            recorder.waitForPublication()
        }
        let modified = try XCTUnwrap(published)
        let replacement = Data("different file".utf8)
        try replacement.write(to: modified, options: .atomic)

        let recovered = expectation(description: "Rebuilt from journal")
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: {
            published = $0
            recovered.fulfill()
        })
        wait(for: [recovered], timeout: 3)
        recorder.waitForPublication()
        let file = try XCTUnwrap(published)
        XCTAssertNotEqual(file, modified)
        XCTAssertEqual(try decode(file).events.first?.data, Data([1, 32, 8, 0, 0]))
        XCTAssertEqual(try Data(contentsOf: modified), replacement)
    }

    func test_finalize_persistsQueueWithoutNetworkOrSender() throws {
        let documents = try XCTUnwrap(root)
        let database = documents.appendingPathComponent("queue.sqlite3")
        let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { url in
            let queue = try ImmediateUploadQueue(documentsURL: documents, databaseURL: database)
            _ = try queue.enqueue(fileURL: url)
        })
        let id = UUID()
        recorder.recordAction(.start, workoutID: id)
        recorder.recordAction(.speed(3.866), workoutID: id)
        recorder.recordAction(.pause, workoutID: id)
        recorder.recordAction(.stop, workoutID: id)
        recorder.recordEffort(7, workoutID: id)
        recorder.finalize()
        recorder.waitForPublication()

        let reopened = try ImmediateUploadQueue(documentsURL: documents, databaseURL: database)
        let pending = try XCTUnwrap(reopened.nextDue())
        XCTAssertEqual(pending.relativePath, "Recordings/" + pending.record.fileName)
        let file = try decode(reopened.fileURL(for: pending))
        XCTAssertEqual(file.events.compactMap(\.action), [
            .motion(.startOrResume), .speedKmh(3.866), .motion(.pause), .motion(.stop), .effort(7)
        ])
    }

    func test_deviceIdentity_survivesLateDiscoveryRotationRecoveryAndRePairing() throws {
        var published: [URL] = []
        var device = TreadmillDevice(id: UUID(), name: "TM12GY")
        let other = TreadmillDevice(id: UUID(), name: "Another treadmill")
        do {
            let recorder = TreadmillRecorder(working: working, recordings: recordings, enqueue: { published.append($0) })
            recorder.identify(device)
            recorder.record("connected", workoutID: walkID)
            device.observe("2A26", bytes: Data("v1.7.0\0".utf8))
            device.observe("2A24", bytes: Data("FS-BT-F5".utf8))
            recorder.identify(device)
            recorder.record("received", workoutID: walkID, service: "180A", characteristic: "2A24", data: Data("FS-BT-F5".utf8))
            recorder.finalize()
            recorder.recordEffort(5, workoutID: UUID())
            recorder.identify(other)
            recorder.record("connected", workoutID: walkID)
            recorder.waitForPublication()
        }
        let recovery = TreadmillRecorder(working: working, recordings: recordings, enqueue: { published.append($0) })
        recovery.waitForPublication()
        XCTAssertEqual(published.count, 3)
        let identities = try published.map { try decode($0).device }
        XCTAssertEqual(identities, [device.protobuf, device.protobuf, other.protobuf])
        XCTAssertEqual(identities.first?.firmware, "v1.7.0")
        XCTAssertEqual(identities.first?.peripheralUuid, device.id.uuidString)
        XCTAssertEqual(identities.last?.hasFirmware, false)
    }

    private func pendingJournal() throws -> URL {
        let urls = try FileManager.default.contentsOfDirectory(at: working, includingPropertiesForKeys: nil)
        return try XCTUnwrap(urls.first { $0.pathExtension == "partial" })
    }

    private func decode(_ file: URL) throws -> TMRecording {
        let gzip = try XCTUnwrap(gzopen(file.path, "rb"))
        defer { gzclose(gzip) }
        var data = Data()
        var buffer = [UInt8](repeating: 0, count: 4096)
        while true {
            let size = gzread(gzip, &buffer, 4096)
            guard size >= 0 else { throw CocoaError(.fileReadCorruptFile) }
            if size == 0 { break }
            data.append(contentsOf: buffer.prefix(Int(size)))
        }
        return try TMRecording(serializedBytes: data)
    }
}
