import ActivityKit
import AVFoundation
import CoreBluetooth
import SwiftUI
import UserNotifications

struct HRVView: View {
    @Environment(\.scenePhase) private var scenePhase
    @Environment(\.colorScheme) private var colorScheme
    @ObservedObject private var manager: BluetoothManager
    @ObservedObject private var continuousRecorder: ContinuousRecorder
    @ObservedObject private var orthostatic: OrthostaticHRV
    @ObservedObject private var eventBridge: HRVEventBridge
    private let isProcessing: Bool

    @State private var showStopRecordingConfirm = false
    @State private var showCustomEventSheet = false
    @State private var customEventText = ""
    @State private var customEventTimestamp: Date?
    @State private var showProtocolSettings = false
    @State private var showResults = false
    @State private var isViewVisible = false
    @State private var hasInitializedView = false

    private let durationOptions: [Int] = [0, 2, 5, 10, 30] + Array(stride(from: 60, through: 3600, by: 60))
    @AppStorage(UserDefaultsKeys.HRV_WARMUP_DURATION) private var warmupDurationSeconds = 2
    @AppStorage(UserDefaultsKeys.HRV_LAYING_DURATION) private var layingDurationSeconds = 60
    @AppStorage(UserDefaultsKeys.HRV_STANDING_DURATION) private var standingDurationSeconds = 60

    init(session: HRVSessionOwner, isProcessing: Bool) {
        self.isProcessing = isProcessing
        manager = session.manager
        continuousRecorder = session.continuousRecorder
        orthostatic = session.continuousRecorder.orthostatic
        eventBridge = session.eventBridge
    }

    private var isCapturing: Bool {
        continuousRecorder.isRunning && manager.isReadyForRecording && continuousRecorder.interruptionMessage == nil
    }

    private var deviceSummary: String {
        "\(manager.deviceName ?? "") \(eventBridge.rawHR) "
            + "(\(eventBridge.derivedHR) RR) bpm "
            + "🔋\(manager.batteryLevel.map { "\($0)%" } ?? "--")"
    }

    var body: some View {
        ScrollView {
            VStack(spacing: 12) {
                recordingStatus
                if manager.isConnected || continuousRecorder.isRunning {
                    connectedHeader
                    orthostaticControls
                    if let status = continuousRecorder.lyingRRStatus {
                        Text(status.rawValue).font(.caption)
                    }
                    orthostaticResultContent
                    SynchronizedSignalGraphs(eventBridge: eventBridge)
                } else if !continuousRecorder.waitingToResume {
                    disconnectedContent
                }
            }
            .padding()
            .frame(maxWidth: .infinity, alignment: .top)
        }
        .scrollBounceBehavior(.basedOnSize)
        .background(isCapturing ? Color(uiColor: .systemBackground) : Color(red: 0.34, green: 0.035, blue: 0.07))
        .environment(\.colorScheme, isCapturing ? colorScheme : .dark)
        .tint(isCapturing ? .accentColor : .white)
        .navigationTitle("HRV")
        .onAppear {
            isViewVisible = true
            updateEventPresentationState()
            if orthostatic.test != nil { UIApplication.shared.isIdleTimerDisabled = true }
            guard !hasInitializedView else { return }
            hasInitializedView = true
            prepareSensor()
        }
        .onDisappear {
            isViewVisible = false
            updateEventPresentationState()
            if orthostatic.test != nil { UIApplication.shared.isIdleTimerDisabled = false }
        }
        .onChange(of: scenePhase) { updateEventPresentationState() }
        .onChange(of: orthostatic.test != nil) { _, testing in
            if isViewVisible { UIApplication.shared.isIdleTimerDisabled = testing }
        }
        .confirmationDialog(
            "Stop continuous recording?",
            isPresented: $showStopRecordingConfirm,
            titleVisibility: .visible
        ) {
            Button("Stop Recording", role: .destructive) {
                let wasRunning = continuousRecorder.isRunning
                continuousRecorder.stop()
                if wasRunning {
                    Self.kickOffIncrementalExport(backfillAfterStop: true)
                    triggerDirectoryUploads()
                }
            }
            Button("Keep Recording", role: .cancel) { }
        } message: {
            Text(orthostatic.test == nil
                 ? "Recording will stay off until you start it again."
                 : "This also cancels the orthostatic test. To keep recording, use Cancel Test instead.")
        }
        .alert(
            item: Binding(
                get: { continuousRecorder.attention },
                set: { value in
                    if value == nil {
                        continuousRecorder.dismissAttention()
                    }
                }
            )
        ) { attention in
            if attention.offersWriteRetry {
                return Alert(
                    title: Text(attention.title),
                    message: Text(attention.message),
                    primaryButton: .default(Text("Retry Save")) {
                        continuousRecorder.retryFailedWrites()
                    },
                    secondaryButton: .cancel(Text("Keep for Later"))
                )
            }
            return Alert(
                title: Text(attention.title),
                message: Text(attention.message),
                dismissButton: .default(Text("OK"))
            )
        }
        .sheet(isPresented: $showCustomEventSheet) {
            VStack(spacing: 16) {
                Text("Log Custom Event")
                    .font(.headline)
                TextField("Enter note…", text: $customEventText)
                    .textFieldStyle(RoundedBorderTextFieldStyle())
                    .padding(.horizontal)
                HStack {
                    Button("Cancel") {
                        customEventText = ""
                        customEventTimestamp = nil
                        showCustomEventSheet = false
                    }
                    Spacer()
                    Button("Save") {
                        if let ts = customEventTimestamp {
                            continuousRecorder.logCustomEvent(customEventText, at: ts)
                        }
                        customEventText = ""
                        customEventTimestamp = nil
                        showCustomEventSheet = false
                    }
                    .disabled(!continuousRecorder.isRunning ||
                              customEventText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                }
                .padding(.horizontal)
            }
            .padding()
            .presentationDetents([.medium])
        }
        .sheet(isPresented: $showProtocolSettings) {
            NavigationStack {
                Form {
                    durationStepper("Warmup", value: $warmupDurationSeconds)
                    durationStepper("Lying down", value: $layingDurationSeconds)
                    durationStepper("Standing", value: $standingDurationSeconds)
                }
                .navigationTitle("Orthostatic Test")
                .navigationBarTitleDisplayMode(.inline)
                .toolbar {
                    ToolbarItem(placement: .confirmationAction) {
                        Button("Done") { showProtocolSettings = false }
                    }
                }
            }
            .presentationDetents([.medium, .large])
        }
        .sheet(isPresented: $showResults) {
            NavigationStack {
                ScrollView {
                    Text(resultDetails)
                        .monospacedDigit()
                        .textSelection(.enabled)
                        .padding()
                        .frame(maxWidth: .infinity, alignment: .topLeading)
                }
                .navigationTitle("Orthostatic Results")
                .toolbar {
                    ToolbarItem(placement: .topBarLeading) {
                        Button("Copy") { UIPasteboard.general.string = resultDetails }
                    }
                    ToolbarItem(placement: .confirmationAction) {
                        Button("Done") { showResults = false }
                    }
                }
            }
            .presentationDetents([.medium, .large])
        }
    }

    private var recordingStatus: some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack {
                if let start = continuousRecorder.captureStart {
                    Image(systemName: isCapturing ? "record.circle.fill" : "exclamationmark.triangle.fill")
                        .foregroundStyle(isCapturing ? Color.red : .orange)
                    Text(isCapturing ? "Continuous" : "Reconnecting")
                    Text(start, style: .timer).monospacedDigit()
                } else if continuousRecorder.waitingToResume {
                    Label("Waiting to resume", systemImage: "antenna.radiowaves.left.and.right")
                } else {
                    Label("Not recording", systemImage: "stop.circle.fill")
                }
                Spacer(minLength: 4)
                if continuousRecorder.isRunning || continuousRecorder.waitingToResume {
                    Button("Stop") { showStopRecordingConfirm = true }
                        .buttonStyle(.bordered)
                        .accessibilityLabel("Stop continuous recording")
                } else if manager.isConnected {
                    Button("Start Recording") { continuousRecorder.start() }
                        .buttonStyle(.borderedProminent)
                        .foregroundStyle(.black)
                }
            }
            .font(.headline)
            if let interruption = continuousRecorder.interruptionMessage {
                Text("Recovering · \(interruption)").font(.caption)
            } else if continuousRecorder.waitingToResume {
                Text("Waiting for the sensor to connect.").font(.caption)
            } else if manager.isConnected && !manager.isReadyForRecording {
                Text(continuousRecorder.isRunning ? "Recording available streams…" : "Waiting for sensor streams…")
                    .font(.caption)
            } else if continuousRecorder.isRunning && !ActivityAuthorizationInfo().areActivitiesEnabled {
                Text("Live Activity unavailable").font(.caption).foregroundStyle(.secondary)
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private var connectedHeader: some View {
        VStack(spacing: 6) {
            HStack {
                Text(deviceSummary)
                    .lineLimit(1)
                    .minimumScaleFactor(0.75)
                Spacer()
                if !continuousRecorder.isRunning && !continuousRecorder.waitingToResume {
                    Button {
                        manager.disconnect()
                        UserDefaults.standard.removeObject(forKey: UserDefaultsKeys.LAST_HRV_DEVICE)
                    } label: {
                        Image(systemName: "bolt.slash")
                    }
                    .accessibilityLabel("Disconnect")
                }
            }
            HStack(spacing: 9) {
                TimelineView(.periodic(from: .now, by: 1)) { timeline in
                    HStack(spacing: 9) {
                        streamStatusLabel("RR", lastReceivedAt: eventBridge.lastRR, now: timeline.date)
                        if manager.connectionState.requiredStreams.contains(.ecg) {
                            streamStatusLabel("ECG", lastReceivedAt: eventBridge.lastECG, now: timeline.date)
                        }
                        if manager.connectionState.requiredStreams.contains(.acc) {
                            streamStatusLabel("ACC", lastReceivedAt: eventBridge.lastACC, now: timeline.date)
                        }
                    }
                }
                Spacer(minLength: 4)
                if continuousRecorder.isRunning {
                    Button("Add Event", systemImage: "plus") {
                        customEventTimestamp = Date()
                        showCustomEventSheet = true
                    }
                    .buttonStyle(.bordered)
                    .controlSize(.small)
                }
            }
        }
    }

    @ViewBuilder
    private var orthostaticControls: some View {
        if let test = orthostatic.test {
            VStack(alignment: .leading, spacing: 8) {
                HStack {
                    VStack(alignment: .leading, spacing: 3) {
                        Text("Orthostatic Test").font(.caption).foregroundStyle(.secondary)
                        HStack {
                            Text(phaseName(test.stage))
                            if let deadline = test.deadline {
                                Text(timerInterval: min(Date(), deadline)...deadline)
                                    .monospacedDigit()
                            }
                        }
                        .font(.headline)
                    }
                    Spacer()
                    Button("Cancel Test") { orthostatic.cancel() }
                        .buttonStyle(.bordered)
                }
                if test.stage == nil && AVAudioSession.sharedInstance().outputVolume < 0.5 {
                    Text("Turn up the volume to hear the stand reminder.").font(.caption)
                }
                if test.stage == .waitingForStanding {
                    Button { orthostatic.startStanding() } label: {
                        Text("Start Standing").frame(maxWidth: .infinity)
                    }
                    .buttonStyle(.borderedProminent)
                }
            }
            .padding(12)
            .background(.quaternary, in: RoundedRectangle(cornerRadius: 12))
        } else {
            VStack(spacing: 6) {
                HStack {
                    Button {
                        continuousRecorder.startOrthostaticTest(
                            OrthostaticProtocol(
                                warmup: TimeInterval(warmupDurationSeconds),
                                laying: TimeInterval(layingDurationSeconds),
                                standing: TimeInterval(standingDurationSeconds)
                            ),
                            graph: eventBridge.graphModel
                        ) { [isProcessing] in
                            if !isProcessing { Self.kickOffIncrementalExport(backfillAfterStop: false) }
                        }
                    } label: {
                        Label("Start Orthostatic Test", systemImage: "figure.stand")
                            .frame(maxWidth: .infinity)
                    }
                    .buttonStyle(.borderedProminent)
                    .disabled(!continuousRecorder.canStartOrthostaticTest)
                    Button { showProtocolSettings = true } label: {
                        Image(systemName: "slider.horizontal.3")
                    }
                    .buttonStyle(.bordered)
                    .accessibilityLabel("Orthostatic test settings")
                }
                Text("Warmup \(duration(warmupDurationSeconds)) · Lying \(duration(layingDurationSeconds)) · Standing \(duration(standingDurationSeconds))")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                if let notice = orthostatic.notice {
                    Text(notice).font(.caption)
                }
            }
        }
    }

    private func phaseName(_ stage: HRVStage?) -> String {
        switch stage {
        case nil: return "Starting in"
        case .preLaying: return "Warmup"
        case .laying: return "Lying down"
        case .waitingForStanding: return "Test cancels in"
        case .standing: return "Standing"
        case .cooldown: return "Cooldown"
        case .done: return "Done"
        case .cancelled: return "Cancelled"
        }
    }

    @ViewBuilder
    private var orthostaticResultContent: some View {
        if orthostatic.test == nil, let laying = orthostatic.metrics?[.laying],
           let standing = orthostatic.metrics?[.standing] {
            Button {
                showResults = true
            } label: {
                HStack {
                    Text(String(format: "Last test · L %.0f ms · S %.0f ms", laying.rmssd, standing.rmssd))
                        .monospacedDigit()
                    Spacer()
                    Label("Details", systemImage: "chevron.right")
                }
                .font(.caption)
                .padding(10)
                .background(.quaternary, in: RoundedRectangle(cornerRadius: 8))
            }
            .buttonStyle(.plain)
        }
    }

    private var resultDetails: String {
        guard let laying = orthostatic.metrics?[.laying], let standing = orthostatic.metrics?[.standing]
        else { return "" }
        let ratio = laying.rmssd > 0 ? String(format: "%.3f×", standing.rmssd / laying.rmssd) : "Unavailable"
        return [
            String(format: "Lying down\n%.1f ms RMSSD · %.1f bpm", laying.rmssd, laying.meanHR),
            String(format: "Standing\n%.1f ms RMSSD · %.1f bpm", standing.rmssd, standing.meanHR),
            "Orthostatic index (standing / lying RMSSD)\n\(ratio)"
        ].joined(separator: "\n\n")
    }

    private func prepareSensor() {
        if !durationOptions.contains(warmupDurationSeconds) { warmupDurationSeconds = 2 }
        if !durationOptions.contains(layingDurationSeconds) { layingDurationSeconds = 60 }
        if !durationOptions.contains(standingDurationSeconds) { standingDurationSeconds = 60 }
        UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound, .badge]) { _, error in
            if let error { CustomLogger.log("Notification authorization error: \(error)") }
        }
        guard !continuousRecorder.isRunning, !continuousRecorder.waitingToResume,
              !manager.isConnected, !manager.connectionState.wantsConnection else { return }
        if let id = UserDefaults.standard.string(forKey: UserDefaultsKeys.LAST_HRV_DEVICE) {
            let device = manager.rememberedDevices.first { $0.id == id }
                ?? BluetoothManager.RememberedDevice(id: id, name: nil, lastSeen: .distantPast)
            manager.connect(to: device)
        } else {
            manager.scanForDevices()
        }
    }

    private func updateEventPresentationState() {
        eventBridge.setPresentationActive(isViewVisible && scenePhase == .active)
    }

    private func duration(_ seconds: Int) -> String {
        seconds < 60 ? "\(seconds)s" : "\(seconds / 60)m"
    }

    private func durationStepper(_ label: String, value: Binding<Int>) -> some View {
        Stepper(
            "\(label) · \(duration(value.wrappedValue))",
            onIncrement: {
                if let next = durationOptions.first(where: { $0 > value.wrappedValue }) {
                    value.wrappedValue = next
                }
            },
            onDecrement: {
                if let previous = durationOptions.last(where: { $0 < value.wrappedValue }) {
                    value.wrappedValue = previous
                }
            }
        )
    }

    @ViewBuilder
    private var disconnectedContent: some View {
        VStack(spacing: 12) {
            if !manager.rememberedDevices.isEmpty {
                VStack(spacing: 8) {
                    HStack {
                        Text("Remembered Devices")
                            .font(.headline)
                        Spacer()
                    }
                    ForEach(manager.rememberedDevices) { device in
                        HStack(spacing: 12) {
                            Text(device.name ?? device.id)
                            Spacer()
                            Button("Connect") {
                                manager.connect(to: device)
                            }
                            Button("Delete") {
                                deleteRememberedDevice(device)
                            }
                        }
                    }
                }
            }

            if manager.isScanning {
                HStack {
                    Button("Stop Scan") { manager.stopScan() }
                    Spacer()
                }
                ForEach(unrememberedDiscoveredDevices, id: \.identifier) { device in
                    HStack {
                        Text(device.name ?? device.identifier.uuidString)
                        Spacer()
                        Button("Connect") {
                            manager.connect(to: device)
                        }
                    }
                }
            } else {
                Button("Scan Devices") { manager.scanForDevices() }
            }
        }
    }

    private var rememberedDeviceIDs: Set<String> {
        Set(manager.rememberedDevices.map(\.id))
    }

    private var unrememberedDiscoveredDevices: [CBPeripheral] {
        manager.discoveredDevices.filter { !rememberedDeviceIDs.contains($0.identifier.uuidString) }
    }

    private func deleteRememberedDevice(_ device: BluetoothManager.RememberedDevice) {
        manager.forgetRememberedDevice(id: device.id)
        if UserDefaults.standard.string(forKey: UserDefaultsKeys.LAST_HRV_DEVICE) == device.id {
            UserDefaults.standard.removeObject(forKey: UserDefaultsKeys.LAST_HRV_DEVICE)
        }
    }

    private func streamStatusLabel(
        _ name: String,
        lastReceivedAt: Date?,
        now: Date
    ) -> some View {
        let age = lastReceivedAt.map {
            max(0, Int(now.timeIntervalSince($0)))
        }
        let isLive = age.map { $0 <= 10 } ?? false
        let detail = age.map { "\($0)s" } ?? "--"
        return HStack(spacing: 4) {
            Image(systemName: "circle.fill")
                .font(.system(size: 6))
                .foregroundColor(isLive ? .green : .orange)
            Text("\(name) \(detail)")
                .monospacedDigit()
        }
        .font(.caption)
    }

    // MARK: - Auto export + upload hooks

    private static func kickOffIncrementalExport(backfillAfterStop: Bool) {
        // Ensure HK permissions are in place, then run a wide incremental export
        HealthKitManager.initialize(startObservers: false) { success in
            guard success else {
                CustomLogger.log("[HRV][IE] HealthKit init failed; skipping incremental export")
                return
            }
            let types = ExportConstants.getSampleTypesOfInterest()
            IncrementalExporter().run(sampleTypes: types, batchSize: 60 * 60 * 24 * 10) { status in
                if let status = status {
                    CustomLogger.log("[HRV][IE][Error] \(status)")
                } else {
                    CustomLogger.log("[HRV][IE][Success] Completed incremental export")
                }
                if backfillAfterStop { kickOffSensorBagBackfill() }
            }
        }
    }

    private static func kickOffSensorBagBackfill() {
        SensorBagPersistence.backfillSavedBagsToHealthKit(onlyPending: true) { summary in
            if let errorMessage = summary.errorMessage {
                CustomLogger.log("[HRV][Backfill][Error] \(errorMessage)")
            } else {
                let message =
                    "[HRV][Backfill] total=\(summary.totalFiles) "
                    + "pending=\(summary.pendingFiles) "
                    + "skipped=\(summary.skippedByMemoryFiles) "
                    + "imported=\(summary.importedFiles) "
                    + "unchanged=\(summary.unchangedFiles) "
                    + "failed=\(summary.failedFiles)"
                CustomLogger.log(message)
            }
        }
    }

    private func triggerDirectoryUploads() {
        DispatchQueue.global(qos: .utility).async {
            DirectoryUploader.uploadAllFromStore(stopOnError: true) { err in
                if let err = err {
                    CustomLogger.log("[HRV][Upload][Error] \(err)")
                } else {
                    CustomLogger.log("[HRV][Upload][Success] Completed uploads after continuous recording")
                }
            }
        }
    }
}
