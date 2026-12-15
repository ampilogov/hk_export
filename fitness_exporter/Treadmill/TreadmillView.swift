import Combine
import SwiftUI

/// Both the standard Heart Rate Service and the Polar SDK feed SensorEvent.
struct TreadmillPulse {
    let bpm: Int
    let date: Date

    init?(sample: HRSample, date: Date) {
        guard sample.value > 0, !(sample.contactSupported == true && sample.contactDetected == false) else {
            return nil
        }
        bpm = sample.value
        self.date = date
    }

    func isFresh(at now: Date) -> Bool { (0..<5).contains(now.timeIntervalSince(date)) }
}

struct TreadmillView: View {
    @ObservedObject var manager: BluetoothManager
    @ObservedObject private var session = TreadmillSession.shared
    @ObservedObject private var link = TreadmillSession.shared.bluetooth
    @State private var closeOffline = false
    @AppStorage(TreadmillPresets.key) private var presets = TreadmillPresets()
    private enum Panel: String, Identifiable {
        case diagnostics, rating, pairing
        var id: String { rawValue }
    }
    @State private var panel: Panel?
    @State private var promptedWalk: UUID?
    @State private var pulse: TreadmillPulse?
    @State private var visible = false

    private var data: TreadmillState { session.state }
    private var active: Bool { session.recording }
    private var interrupted: Bool {
        active && (!link.isReady || link.haltDelayed || data.phase == .unknown || data.phase == .coasting)
    }

    var body: some View {
        GeometryReader { geometry in
            let wide = geometry.size.width > geometry.size.height
            let compact = geometry.size.height < 600
            VStack(spacing: compact ? 6 : 12) {
                header
                if active {
                    if wide {
                        HStack(spacing: 12) {
                            VStack { metrics; controls }.frame(maxWidth: 250)
                            adjustments(wide: true)
                        }
                    } else {
                        metrics
                        adjustments(wide: false)
                        controls
                    }
                } else {
                    idle(wide: wide)
                }
            }
            .padding(.horizontal, compact ? 10 : 16)
            .padding(.vertical, compact ? 3 : 8)
            .frame(width: geometry.size.width, height: geometry.size.height)
            .dynamicTypeSize(...DynamicTypeSize.large)
        }
        .background(Color(uiColor: .systemGroupedBackground))
        .confirmationDialog("End recording without stopping the treadmill?", isPresented: $closeOffline,
                            titleVisibility: .visible) {
            Button("End recording", role: .destructive, action: session.endRecording)
        } message: {
            Text("Use the remote to stop the belt. Only the recorded intervals will be saved.")
        }
        .sheet(item: $panel) { selected in
            NavigationStack {
                ScrollView {
                    VStack(alignment: .leading, spacing: 15) {
                        switch selected {
                        case .pairing: pairing
                        case .rating:
                            if let workout = session.pending.first {
                                TreadmillRating(workout: workout, session: session).id(workout.id)
                            }
                        case .diagnostics:
                            LabeledContent("Bluetooth", value: link.connection)
                            if link.connected { LabeledContent("Live feeds", value: link.activeFeeds) }
                            Text(link.lastConnectionEvent).font(.footnote).foregroundStyle(.secondary)
                            if let issue = link.issue { Text(issue).foregroundStyle(.orange) }
                            if link.engaged && !link.connected && link.paired {
                                Button("Retry connection") { link.retry() }
                            }
                            if let problem = session.problem {
                                Text(problem).foregroundStyle(.red)
                                Button("Dismiss warning") { session.problem = nil }
                            }
                            if let error = session.healthError {
                                Text(error).foregroundStyle(.red)
                                Button("Retry Health save", action: session.refreshEffort)
                            }
                            if let message = session.healthMessage { Text(message) }
                            if let saved = data.walk?.beforePause, data.phase == .walking { restoreControls(saved) }
                            if !data.history.isEmpty { TreadmillCharts(points: data.history, detailed: false) }
                            details
                            if active {
                                Button("End recording without stopping", role: .destructive) {
                                    panel = nil
                                    closeOffline = true
                                }
                            }
                        }
                    }.padding().frame(maxWidth: .infinity, alignment: .leading)
                }
                .navigationTitle(selected == .diagnostics ? "Diagnostics" :
                                    selected == .rating ? "Walk complete" :
                                    "Pair treadmill")
                .navigationBarTitleDisplayMode(.inline)
                .toolbar {
                    if selected == .rating {
                        Button("Later") { panel = nil }.disabled(session.saving)
                    } else {
                        Button("Done") { panel = nil }
                    }
                }
                .interactiveDismissDisabled(selected == .rating && session.saving)
            }
            .presentationDetents(selected == .diagnostics ? [.large] : [.medium, .large])
        }
        .onChange(of: panel) { old, new in
            if old == .pairing && new == nil && !link.paired { session.disconnect() }
        }
        .onChange(of: link.candidateID) { _, id in
            if id != nil { panel = .pairing }
            else if panel == .pairing { panel = nil }
        }
        .onChange(of: session.pending.first?.id, initial: true) { _, id in
            if id == nil && panel == .rating { panel = nil }
            else { presentEffortIfNeeded() }
        }
        .onReceive(manager.sensorPublisher.filter { event in
            if case .hrSamples = event.data { return true }
            return false
        }.receive(on: DispatchQueue.main)) { event in
            guard manager.isConnected, case .hrSamples(let samples) = event.data else { return }
            pulse = samples.samples.last.flatMap { TreadmillPulse(sample: $0, date: event.timestamp) }
        }
        .onChange(of: manager.connectionState.generation) { _, _ in pulse = nil }
        .onChange(of: manager.deviceName) { _, _ in pulse = nil }
        .onChange(of: manager.isConnected) { _, _ in pulse = nil }
        .onAppear {
            visible = true
            updateScreen()
            presentEffortIfNeeded()
        }
        .onDisappear { visible = false; updateScreen(); session.disconnect() }
        .onChange(of: active) { _, moving in
            if moving { panel = nil }
            else { presentEffortIfNeeded() }
            updateScreen()
        }
    }

    // The start gate lives in the session. A pending rating must never trap
    // the user in a sheet or block access to the pairing settings.
    private func presentEffortIfNeeded() {
        guard visible, !active, let id = session.pending.first?.id, promptedWalk != id else { return }
        promptedWalk = id
        panel = .rating
    }

    private func updateScreen() { UIApplication.shared.isIdleTimerDisabled = visible && active }

    private var status: String {
        if data.requiresManualEnd { return "Recording interrupted" }
        if link.haltDelayed { return "Check belt · use remote" }
        if link.haltUnconfirmed { return link.pendingCommand == .pause ? "Pause requested" : "Stop requested" }
        if active && !link.isReady { return "Signal lost · use remote" }
        if active && data.walk == nil { return "Starting…" }
        if link.pendingCommand == .start { return "Resuming…" }
        if active && data.halting && data.phase != .paused { return "Waiting for belt" }
        return active ? data.phase.rawValue : "Treadmill"
    }

    private var header: some View {
        HStack(spacing: 8) {
            if active {
                Circle().fill(interrupted ? Color.orange : Color.green).frame(width: 10, height: 10)
            }
            Text(status).font(.title2.bold()).lineLimit(1).minimumScaleFactor(0.6)
            Spacer(minLength: 0)
            if active && manager.isConnected {
                TimelineView(.periodic(from: .now, by: 1)) { context in
                    let bpm = pulse?.isFresh(at: context.date) == true ? pulse?.bpm : nil
                    Label(bpm.map(String.init) ?? "—", systemImage: "heart.fill")
                        .foregroundStyle(.pink).monospacedDigit().accessibilityHint("Beats per minute")
                }
            }
            Button { panel = .diagnostics } label: {
                Image(systemName: "chart.xyaxis.line").font(.title3).frame(width: 44, height: 44)
            }.accessibilityLabel("Charts and diagnostics")
        }.frame(height: 44)
    }

    private var warning: String? {
        if data.requiresManualEnd {
            return "Treadmill counters reset. End the previous recording. Use the remote for the belt."
        }
        return session.problem ?? link.issue ?? session.healthError
    }

    private func idle(wide: Bool) -> some View {
        let layout = wide ? AnyLayout(HStackLayout(spacing: 20)) : AnyLayout(VStackLayout(spacing: 18))
        return layout {
            VStack(spacing: 14) {
                if link.engaged {
                    if !link.isReady { ProgressView() }
                    Text(link.isReady ? data.phase.rawValue : link.connection).font(.title2.bold())
                    if let reading = data.reading {
                        Text(String(format: "%.1f mph   ·   %.0f%% incline", reading.speed / 1.609344, reading.grade ?? 0))
                            .font(.headline.monospacedDigit())
                    }
                    Text("Preview only · No recording").foregroundStyle(.secondary)
                } else if let last = session.lastWalk {
                    Label("Last walk", systemImage: "figure.walk").font(.headline).foregroundStyle(.teal)
                    Text(last.start.formatted(date: .abbreviated, time: .shortened)).foregroundStyle(.secondary)
                    Text(duration(last.seconds)).font(.system(size: 42, weight: .bold, design: .rounded))
                    HStack {
                        metric("Distance", String(format: "%.3f km", last.distance / 1000))
                        Divider().frame(height: 35)
                        metric("Est. ascent", String(format: "%.1f m", last.ascent))
                    }
                } else {
                    Image(systemName: "figure.walk").font(.system(size: 60)).foregroundStyle(.teal)
                    Text("Ready for a walk?").font(.title2.bold())
                }
            }
            .monospacedDigit().padding(18).frame(maxWidth: .infinity, maxHeight: .infinity)
            .background(.background, in: RoundedRectangle(cornerRadius: 24))
            VStack(spacing: 10) {
                if let warning {
                    Button(warning) { panel = .diagnostics }.foregroundStyle(.orange)
                } else if !link.engaged && session.pending.isEmpty {
                    Text("Wake the treadmill with the remote, then connect.").foregroundStyle(.secondary)
                }
                if !session.pending.isEmpty {
                    Button("Rate last walk") { panel = .rating }.buttonStyle(WalkButtonStyle(tint: .teal))
                } else if !link.engaged {
                    Button(link.paired ? "Connect" : "Pair treadmill", action: session.connect)
                        .buttonStyle(WalkButtonStyle(tint: .accentColor)).disabled(session.startBlocked)
                } else {
                    if link.isReady {
                        let phase = data.phase
                        Button(phase == .walking ? "Record current walk" :
                                phase == .paused ? "Resume and record" : "Start workout") {
                            session.startWorkout(from: phase)
                        }
                        .id(phase)
                        .buttonStyle(WalkButtonStyle(tint: .accentColor))
                        .disabled(![.idle, .walking, .paused].contains(phase) || session.startBlocked)
                    }
                    Button("Disconnect", action: session.disconnect).frame(minHeight: 44)
                }
            }.multilineTextAlignment(.center).frame(maxWidth: .infinity)
        }
    }

    @ViewBuilder private var pairing: some View {
        if let id = link.candidateID {
            Text("TM12GY · \(id.uuidString.suffix(6))").font(.title2.bold())
            Text("Confirm this is your treadmill. Use one app at a time.")
            Button("Pair treadmill") { link.confirmPairing(id) }.buttonStyle(.borderedProminent)
            Button("Cancel", action: session.disconnect)
        }
    }

    private func duration(_ seconds: Double) -> String {
        let s = Int(seconds.rounded())
        return String(format: "%02d:%02d:%02d", s / 3600, s / 60 % 60, s % 60)
    }

    private func metric(_ title: String, _ value: String) -> some View {
        VStack(spacing: 3) {
            Text(title).font(.caption).foregroundStyle(.secondary)
            Text(value).font(.title3.bold()).lineLimit(1).minimumScaleFactor(0.6)
        }.frame(maxWidth: .infinity)
    }

    private var metrics: some View {
        VStack(spacing: 5) {
            HStack(spacing: 5) {
                metric("Active time", duration(data.walk?.activeSeconds ?? 0))
                metric("Distance", String(format: "%.3f km", (data.walk?.integrated ?? 0) / 1000))
                metric("Est. ascent", String(format: "%.1f m", data.walk?.climb ?? 0))
            }.monospacedDigit()
            if let warning {
                Text(warning).font(.caption.bold()).foregroundStyle(.orange).lineLimit(2)
            }
        }.padding(9).background(.background, in: RoundedRectangle(cornerRadius: 15))
    }

    private func adjustments(wide: Bool) -> some View {
        HStack(spacing: 12) {
            adjustment(speed: false, wide: wide)
            adjustment(speed: true, wide: wide)
        }
    }

    private func adjustment(speed: Bool, wide: Bool) -> some View {
        let value = speed ? data.reading.map { $0.speed / 1.609344 } : data.reading?.grade
        let target = speed ? data.lastSpeedTarget.map { $0 / 1.609344 } : data.lastGradeTarget
        let adjusting = speed ? data.adjustingSpeed : data.adjustingGrade
        let current = adjusting ? target : value
        let scale = speed ? 10.0 : 1.0
        let selected = current.map { Int(($0 * scale).rounded()) }
        let bounds = speed ? 6...38 : 0...15
        let name = speed ? "Speed" : "Incline"
        let tint = speed ? Color.blue : Color.teal
        let levels = speed ? presets.tenths : [0, 5, 10, 15]
        let rows = wide ? [levels] : [Array(levels.prefix(2)), Array(levels.suffix(2))]
        let enabled = link.isReady && !link.haltUnconfirmed && link.pendingCommand == nil &&
            data.phase == .walking && !data.halting && value != nil
        func label(_ number: Double) -> String { String(format: speed ? "%.1f" : "%.0f", number) }
        func set(_ amount: Int) {
            session.command(speed ? .speed(min(6.11, Double(amount) / 10 * 1.609344)) : .incline(Double(amount)))
        }
        return VStack(spacing: wide ? 4 : 8) {
            VStack(spacing: 1) {
                Text(speed ? "Speed · mph" : "Incline · %").font(.subheadline.bold()).foregroundStyle(.secondary)
                HStack(spacing: 5) {
                    Text(value.map(label) ?? "—").font(.system(size: wide ? 26 : 38, weight: .bold, design: .rounded))
                    if adjusting, let target {
                        Text("→ " + label(target)).font(.headline).foregroundStyle(tint)
                    }
                }.lineLimit(1).minimumScaleFactor(0.65)
            }.monospacedDigit()
            ForEach([1, -1], id: \.self) { direction in
                let next = (selected ?? 0) + direction
                Button { set(next) } label: {
                    Image(systemName: direction > 0 ? "plus" : "minus")
                        .font(.system(size: wide ? 29 : 40, weight: .semibold))
                        .frame(maxWidth: .infinity, minHeight: 44, maxHeight: .infinity)
                        .background(tint.opacity(direction > 0 ? 0.22 : 0.12), in: RoundedRectangle(cornerRadius: 19))
                        .contentShape(Rectangle())
                }
                .buttonStyle(.plain).disabled(!enabled || !bounds.contains(next))
                .accessibilityLabel("\(direction > 0 ? "Increase" : "Decrease") \(name)")
            }
            ForEach(rows.indices, id: \.self) { row in
                HStack(spacing: 5) {
                    ForEach(rows[row], id: \.self) { level in
                        Button { set(level) } label: {
                            Text(label(Double(level) / scale)).font(.headline.monospacedDigit())
                                .minimumScaleFactor(0.7).lineLimit(1)
                                .frame(maxWidth: .infinity, minHeight: 44)
                                .background(selected == level ? tint.opacity(0.35) : Color(uiColor: .secondarySystemGroupedBackground),
                                            in: RoundedRectangle(cornerRadius: 12))
                                .contentShape(Rectangle())
                        }.buttonStyle(.plain).disabled(!enabled)
                        .allowsHitTesting(selected != level)
                        .accessibilityAddTraits(selected == level ? .isSelected : [])
                        .accessibilityLabel("\(name) \(label(Double(level) / scale)) \(speed ? "mph" : "percent")")
                    }
                }
            }
        }
        .frame(maxWidth: .infinity)
    }

    @ViewBuilder private func restoreControls(_ saved: TreadmillSettingsSnapshot) -> some View {
        if let reading = data.reading {
            let speedDiffers = abs(reading.speed - saved.speed) > 0.05 && (0.96...6.11).contains(saved.speed)
            let gradeDiffers = reading.grade != saved.grade && (0...15).contains(saved.grade)
            if speedDiffers || gradeDiffers {
                VStack(alignment: .leading, spacing: 6) {
                    Text("Before pause").font(.caption).foregroundStyle(.secondary)
                    HStack {
                        if speedDiffers {
                            Button(String(format: "Set %.1f mph", saved.speed / 1.609344)) {
                                session.command(.speed(saved.speed))
                            }
                        }
                        if gradeDiffers {
                            Button(String(format: "Set %.0f%% incline", saved.grade)) {
                                session.command(.incline(saved.grade))
                            }
                        }
                    }.buttonStyle(.bordered).controlSize(.large)
                }
                .disabled(!link.isReady || link.pendingCommand != nil || data.halting)
            }
        }
    }

    private var controls: some View {
        HStack(spacing: 10) {
            if interrupted {
                Button("End recording") { closeOffline = true }.buttonStyle(WalkButtonStyle(tint: .orange))
            } else if data.phase == .paused, data.walk != nil {
                Button("Resume") { session.command(.start) }
                    .buttonStyle(WalkButtonStyle(tint: .blue))
                    .disabled(link.pendingCommand != nil || link.haltUnconfirmed)
            } else {
                Button("Pause") { session.command(.pause) }
                    .buttonStyle(WalkButtonStyle(tint: .blue))
                    .disabled(data.walk == nil || !link.canStop || link.pendingCommand?.reducesMotion == true)
            }
            Button("Finish") { session.command(.stop) }
                .buttonStyle(WalkButtonStyle(tint: .red))
                .disabled(!link.canStop || link.pendingCommand == .stop)
        }
    }

    private var details: some View {
        VStack(alignment: .leading, spacing: 9) {
            if let totals = data.walk {
                if totals.partial { Text("Partial workout data").foregroundStyle(.orange) }
                LabeledContent("Signal gaps", value: String(totals.gaps))
                LabeledContent("Device time", value: duration(Double(totals.elapsed)))
                LabeledContent("Device distance", value: totals.distance.map { "\($0) m" } ?? "—")
                LabeledContent("Integrated speed", value: String(format: "%.2f m", totals.integrated))
                if let d = totals.distance {
                    LabeledContent("Difference", value: String(format: "%+.2f m", totals.integrated - Double(d)))
                }
                LabeledContent("Device ascent", value: totals.ascent.map { "\($0) m" } ?? "—")
                LabeledContent("Speed × est. grade", value: String(format: "%.2f m", totals.climb))
                LabeledContent("Distance × grade", value: String(format: "%.2f m", totals.distanceClimb))
                Text("Estimated ascent assumes a six-second rise from 0 to 15%.")
                    .foregroundStyle(.secondary)
                Text("Health preview").font(.headline)
                Text(totals.health.preview).foregroundStyle(.secondary)
            }
            if manager.isConnected {
                LabeledContent("Heart rate sensor", value: manager.deviceName ?? "Bluetooth")
            }
            if !data.history.isEmpty { TreadmillCharts(points: data.history, detailed: true) }
        }.font(.footnote).monospacedDigit().padding(.top)
    }
}

private struct WalkButtonStyle: ButtonStyle {
    @Environment(\.isEnabled) private var enabled
    let tint: Color

    func makeBody(configuration: Configuration) -> some View {
        configuration.label.font(.headline).lineLimit(1).minimumScaleFactor(0.65)
            .frame(maxWidth: .infinity, minHeight: 56)
            .foregroundStyle(.white)
            .background(tint, in: RoundedRectangle(cornerRadius: 17))
            .opacity(enabled ? (configuration.isPressed ? 0.65 : 1) : 0.4)
    }
}

private struct TreadmillRating: View {
    let workout: TreadmillHealthWorkout
    @ObservedObject var session: TreadmillSession
    @State private var rating: Int?
    private var summary: String {
        var draft = workout
        draft.effort = rating
        return draft.preview
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text("How hard was this walk?").font(.headline)
            Text(workout.start.formatted(date: .abbreviated, time: .standard)).font(.caption)
            if session.pending.count > 1 {
                Text("\(session.pending.count) walks need effort · oldest first")
                    .font(.footnote).foregroundStyle(.secondary)
            }
            if workout.savedWorkoutID != nil {
                Label("Walk saved to Health", systemImage: "checkmark.circle")
                    .font(.footnote).foregroundStyle(.secondary)
            }
            Text("Rate this walk before starting another one.").font(.footnote).foregroundStyle(.secondary)
            Text(summary).font(.footnote).foregroundStyle(.secondary)
            LazyVGrid(columns: Array(repeating: GridItem(.flexible()), count: 5)) {
                ForEach(1...10, id: \.self) { value in
                    Button { rating = value } label: {
                        Text("\(value)").frame(maxWidth: .infinity, minHeight: 44)
                            .background(rating == value ? Color.accentColor : .secondary.opacity(0.1),
                                        in: RoundedRectangle(cornerRadius: 10))
                            .foregroundStyle(rating == value ? Color.white : .primary)
                    }
                }
            }
            .disabled(session.saving)
            HStack { Text("Easy"); Spacer(); Text("All out") }.font(.caption)
            Button(session.saving ? "Saving…" : "Done") {
                if let rating { session.rate(workout, effort: rating) }
            }
            .buttonStyle(.borderedProminent).controlSize(.large)
            .disabled(rating == nil || session.saving)
            if let error = session.healthError {
                Text(error).font(.footnote).foregroundStyle(.red)
            }
        }.padding().background(.background, in: RoundedRectangle(cornerRadius: 18))
    }
}
