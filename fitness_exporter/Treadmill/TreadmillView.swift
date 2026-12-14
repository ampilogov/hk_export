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
    private enum Panel: String, Identifiable {
        case diagnostics, rating, pairing, restore
        var id: String { rawValue }
    }
    @State private var panel: Panel?
    @State private var pulse: TreadmillPulse?
    @State private var visible = false

    private var data: TreadmillState { session.state }
    private var totals: TreadmillWalk? { data.showingMachineTotals ? nil : data.walk ?? data.completed }
    private var active: Bool { data.walk != nil || data.phase == .countdown || link.pendingCommand == .start }
    private var mint: Color { Color(red: 0.39, green: 0.94, blue: 0.8) }

    var body: some View {
        GeometryReader { geometry in
            let wide = geometry.size.width > geometry.size.height
            let compact = geometry.size.height < 650
            let gap: CGFloat = compact ? 6 : 10
            VStack(spacing: gap) {
                header
                if wide {
                    HStack(spacing: 12) {
                        console(compact: true)
                        VStack(spacing: 6) {
                            statistics(compact: true)
                            controls
                        }
                    }
                } else {
                    console(compact: compact)
                    statistics(compact: compact)
                    trends
                    controls
                }
            }
            .padding(.horizontal, compact ? 10 : 16)
            .padding(.vertical, compact ? 3 : 8)
            .frame(width: geometry.size.width, height: geometry.size.height)
            .dynamicTypeSize(...DynamicTypeSize.large)
        }
        .background(Color(uiColor: .systemGroupedBackground))
        .sheet(item: $panel) { selected in
            NavigationStack {
                ScrollView {
                    VStack(alignment: .leading, spacing: 15) {
                        switch selected {
                        case .pairing: pairing
                        case .restore:
                            if let saved = data.walk?.beforePause { restoreControls(saved) }
                        case .rating:
                            if let workout = session.pending.first {
                                TreadmillRating(workout: workout, session: session).id(workout.id)
                            }
                        case .diagnostics:
                            LabeledContent("Bluetooth", value: link.connection)
                            Text(link.lastConnectionEvent).font(.footnote).foregroundStyle(.secondary)
                            if let issue = link.issue { Text(issue).foregroundStyle(.orange) }
                            if !link.connected && link.paired {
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
                            TreadmillCharts(points: data.history, detailed: false)
                            details
                        }
                    }.padding().frame(maxWidth: .infinity, alignment: .leading)
                }
                .navigationTitle(selected == .diagnostics ? "Diagnostics" :
                                    selected == .rating ? "Walk complete" :
                                    selected == .restore ? "Restore settings" : "Pair treadmill")
                .navigationBarTitleDisplayMode(.inline)
                .toolbar {
                    if selected != .rating { Button("Done") { panel = nil } }
                }
                .interactiveDismissDisabled(selected == .rating)
            }
            .presentationDetents(selected == .diagnostics ? [.large] : [.medium, .large])
        }
        .onChange(of: panel) { old, new in
            if old == .pairing && new == nil && !link.paired { link.cancelPairing() }
        }
        .onChange(of: link.candidateID) { _, id in
            if id != nil { panel = .pairing }
            else if panel == .pairing { panel = nil }
        }
        .onChange(of: session.pending.first?.id, initial: true) { _, id in
            if id != nil && !active && visible { panel = .rating }
            else if id == nil && panel == .rating { panel = nil }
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
            if !active && !session.pending.isEmpty { panel = .rating }
        }
        .onDisappear { visible = false; updateScreen() }
        .onChange(of: active) { _, moving in
            if moving { panel = nil }
            else if visible && !session.pending.isEmpty { panel = .rating }
            updateScreen()
        }
    }

    private func updateScreen() { UIApplication.shared.isIdleTimerDisabled = visible && active }

    private var notice: String? {
        if data.walk != nil && data.reading == nil { return "Belt state unknown. Use the remote." }
        if let problem = session.problem ?? link.issue ?? session.healthError { return problem }
        if !active && !session.pending.isEmpty { return "Effort needed" }
        if data.phase == .walking, let saved = data.walk?.beforePause, let reading = data.reading,
           abs(reading.speed - saved.speed) > 0.05 || saved.grade != reading.grade { return "Before pause" }
        if totals?.partial == true { return "Partial data" }
        return session.healthMessage
    }

    private var header: some View {
        HStack(spacing: 8) {
            VStack(alignment: .leading, spacing: 1) {
                Text("Treadmill").font(.title2.bold())
                HStack(spacing: 5) {
                    Circle().fill(link.isReady ? Color.green : .orange).frame(width: 7, height: 7)
                    Text(link.connection).font(.caption.weight(.medium)).foregroundStyle(.secondary)
                }
            }.lineLimit(1).minimumScaleFactor(0.75)
            Spacer(minLength: 0)
            if let notice {
                Button {
                    if !active && !session.pending.isEmpty { panel = .rating }
                    else if data.phase == .walking && data.walk?.beforePause != nil &&
                                session.problem == nil && link.issue == nil { panel = .restore }
                    else { panel = .diagnostics }
                } label: {
                    Text(notice).font(.caption.weight(.semibold)).lineLimit(2).minimumScaleFactor(0.85)
                }
            }
            if !link.paired {
                Button(link.pairing ? "Cancel" : "Pair") {
                    if link.pairing { link.cancelPairing() } else { link.pair() }
                }.buttonStyle(.borderedProminent)
            } else if !link.connected {
                Button("Retry", action: link.retry).buttonStyle(.bordered)
            }
            Button { panel = .diagnostics } label: {
                Image(systemName: "chart.xyaxis.line").font(.title3).frame(width: 44, height: 44)
            }.accessibilityLabel("Diagnostics")
        }.frame(height: 48)
    }

    private var trends: some View {
        HStack(spacing: 10) {
            trend("Speed", color: .teal) { $0.speed / 1.609344 }
            trend("Reported incline", color: .indigo) { $0.incline }
        }
        .frame(maxHeight: .infinity)
        .opacity(data.history.isEmpty ? 0.55 : 1)
    }

    private func trend(_ title: String, color: Color, value: @escaping (TreadmillPoint) -> Double?) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            HStack {
                Text(title).font(.caption.bold())
                Spacer()
                Text(data.history.isEmpty ? "Workout" : duration(Int(data.history.chartDuration))).font(.caption2).foregroundStyle(.secondary)
            }
            Canvas { context, size in
                let points = data.history
                let peak = max(1, points.compactMap(value).max() ?? 0)
                var path = Path()
                var segment: Int?
                for i in 0...2 {
                    let y = size.height * CGFloat(i) / 2
                    var grid = Path()
                    grid.move(to: .init(x: 0, y: y))
                    grid.addLine(to: .init(x: size.width, y: y))
                    context.stroke(grid, with: .color(.secondary.opacity(0.20)))
                }
                for point in points {
                    guard let v = value(point) else { segment = nil; continue }
                    let xy = CGPoint(x: size.width * points.position(of: point),
                                     y: size.height * (1 - v / peak))
                    if segment == point.segment { path.addLine(to: xy) } else { path.move(to: xy) }
                    segment = point.segment
                }
                context.stroke(path, with: .color(color), lineWidth: 2)
            }
        }.padding(10).background(.background, in: RoundedRectangle(cornerRadius: 14))
    }

    @ViewBuilder private var pairing: some View {
        if let id = link.candidateID {
            VStack {
                Text("TM12GY • \(id.uuidString.suffix(6))").font(.headline)
                Text("Confirm this is your treadmill. Turn off any other nearby TM12GY before pairing.")
                    .font(.footnote)
                HStack {
                    Button("Cancel", action: link.cancelPairing)
                    Button("Remember treadmill") { link.confirmPairing(id) }.buttonStyle(.borderedProminent)
                }
            }
        } else {
            Button(action: link.pair) {
                Label("Pair TM12GY", systemImage: "antenna.radiowaves.left.and.right")
                    .frame(maxWidth: .infinity)
            }.buttonStyle(.borderedProminent).controlSize(.large)
        }
    }

    private var status: String {
        if link.pendingCommand == .stop { return "Stopping…" }
        if link.pendingCommand == .pause { return "Pausing…" }
        if link.pendingCommand == .start { return "Starting…" }
        if data.phase == .idle && data.completed != nil { return "Finished" }
        return data.phase.rawValue
    }

    private func console(compact: Bool) -> some View {
        VStack(spacing: compact ? 4 : 8) {
            HStack {
                Label(status, systemImage: "figure.walk")
                    .foregroundStyle(mint)
                Spacer()
                TimelineView(.periodic(from: .now, by: 1)) { context in
                    let bpm = manager.isConnected && pulse?.isFresh(at: context.date) == true ? pulse?.bpm : nil
                    Label((bpm.map(String.init) ?? "—") + " bpm", systemImage: "heart.fill")
                        .foregroundStyle(bpm == nil ? Color.white.opacity(0.45) : .pink)
                        .accessibilityHint(manager.deviceName ?? "Bluetooth heart rate sensor")
                }
            }.font(.subheadline.bold())
            Text(duration(totals.map { Int($0.activeSeconds.rounded()) } ?? data.observedElapsed ?? 0))
                .font(.system(size: compact ? 37 : 50, weight: .semibold, design: .rounded))
                .monospacedDigit().lineLimit(1).minimumScaleFactor(0.6)
            Divider().overlay(.white.opacity(0.2))
            HStack(spacing: 20) {
                adjustment(speed: true, compact: compact)
                adjustment(speed: false, compact: compact)
            }
        }
        .padding(compact ? 8 : 15)
        .foregroundStyle(.white)
        .background(LinearGradient(colors: [Color(red: 0.08, green: 0.19, blue: 0.23),
                                            Color(red: 0.06, green: 0.10, blue: 0.16)],
                                   startPoint: .topLeading, endPoint: .bottomTrailing),
                    in: RoundedRectangle(cornerRadius: 24, style: .continuous))
    }

    private func duration(_ seconds: Int) -> String {
        String(format: "%02d:%02d:%02d", seconds / 3600, seconds / 60 % 60, seconds % 60)
    }

    private var gradeHint: String {
        guard let reported = data.reading?.grade, let estimate = data.walk?.estimatedGrade,
              reported - estimate > 0.1 else { return " " }
        return String(format: "Est. %.1f%% ↑", estimate)
    }

    private func adjustment(speed: Bool, compact: Bool) -> some View {
        let value = speed ? data.reading.map { $0.speed / 1.609344 } : data.reading?.grade
        let target = speed ? data.lastSpeedTarget.map { $0 / 1.609344 } : data.lastGradeTarget
        let name = speed ? "Speed" : "Incline"
        let format = speed ? "%.1f" : "%.0f"
        let adjusting = speed ? data.adjustingSpeed : data.adjustingGrade
        return VStack(spacing: compact ? 1 : 4) {
            Text(speed ? "Speed · mph" : "Incline · %").font(.subheadline)
            Text(value.map { String(format: format, $0) } ?? "—")
                .font(.system(size: compact ? 27 : 35, weight: .medium, design: .rounded)).monospacedDigit()
            Text(adjusting ? target.map { "Target " + String(format: format, $0) } ?? " " :
                 speed ? " " : gradeHint)
                .font(.caption).foregroundStyle(mint)
            HStack(spacing: 8) {
                ForEach([-1, 1], id: \.self) { direction in
                    let step = speed ? 0.1 : 1
                    let base = ((adjusting ? target : nil) ?? value ?? 0) / step
                    let next = (base.rounded() + Double(direction)) * step
                    Button {
                        session.command(speed ? .speed(min(6.11, max(0.96, next * 1.609344))) : .incline(next))
                    } label: {
                        Image(systemName: direction > 0 ? "plus" : "minus")
                            .frame(maxWidth: .infinity, minHeight: 46)
                            .background(.white.opacity(0.13), in: RoundedRectangle(cornerRadius: 12))
                    }
                    .disabled(!link.isReady || link.pendingCommand != nil || data.phase != .walking ||
                              data.halting || value == nil || next < (speed ? 0.59 : 0) || next > (speed ? 3.81 : 15))
                    .accessibilityLabel("\(direction > 0 ? "Increase" : "Decrease") \(name)")
                }
            }
        }.frame(maxWidth: .infinity)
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

    private func statistics(compact: Bool) -> some View {
        let meters = totals?.integrated ?? data.observedDistance.map(Double.init)
        let gain = totals?.climb ?? data.observedAscent.map(Double.init)
        let distance = meters.map { String(format: "%.3f km", $0 / 1000) }
        let ascent = gain.map { String(format: "%.1f m", $0) }
        return HStack(spacing: 10) {
            stat(compact, "Distance", distance, "point.topleft.down.to.point.bottomright.curvepath")
            stat(compact, totals == nil ? "Ascent" : "Est. ascent", ascent, "mountain.2")
        }
    }

    private func stat(_ compact: Bool, _ title: String, _ number: String?, _ icon: String) -> some View {
        VStack(alignment: .leading, spacing: 5) {
            Label(title, systemImage: icon).font(.subheadline).foregroundStyle(.secondary)
            Text(number ?? "—").font(.title2.bold()).monospacedDigit().lineLimit(1).minimumScaleFactor(0.65)
        }.frame(maxWidth: .infinity, alignment: .leading).padding(compact ? 7 : 11)
            .background(.background, in: RoundedRectangle(cornerRadius: 18))
    }

    private var controls: some View {
        HStack {
            if link.pendingCommand == .start || data.phase == .walking || data.phase == .countdown || data.phase == .coasting ||
                (active && data.phase == .unknown) {
                Button { session.command(.pause) } label: {
                    Label("Pause", systemImage: "pause.fill").frame(maxWidth: .infinity)
                }.disabled(!link.canStop || link.pendingCommand == .stop || link.pendingCommand == .pause)
            } else if !session.pending.isEmpty && data.walk == nil {
                Button { panel = .rating } label: {
                    Label("Rate walk", systemImage: "gauge.with.dots.needle.50percent")
                        .frame(maxWidth: .infinity)
                }
            } else {
                Button { session.command(.start) } label: {
                    Label(data.phase == .paused ? "Resume" : "Start", systemImage: "play.fill")
                        .frame(maxWidth: .infinity)
                }.disabled(!link.isReady || link.pendingCommand != nil || session.startBlocked ||
                           !(data.phase == .idle || data.phase == .paused))
            }
            Button(role: .destructive) { session.command(.stop) } label: {
                Label(link.pendingCommand == .stop ? "Stopping…" : "Finish", systemImage: "stop.fill")
                    .frame(maxWidth: .infinity)
            }
            .disabled(!link.canStop || !(active || data.phase == .paused) || link.pendingCommand == .stop)
        }.buttonStyle(.borderedProminent).controlSize(.large)
    }

    private var details: some View {
        VStack(alignment: .leading, spacing: 9) {
            if !link.connected && data.walk != nil {
                Button("Close interrupted session", role: .destructive) { closeOffline = true }
                    .confirmationDialog("Finish with the recorded data? This cannot stop the belt.",
                                        isPresented: $closeOffline, titleVisibility: .visible) {
                        Button("Close session", role: .destructive, action: session.closeInterruptedWalk)
                    }
            }
            if let totals {
                LabeledContent("Signal gaps", value: String(totals.gaps))
                LabeledContent("Device time", value: duration(totals.elapsed))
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
                if data.walk != nil {
                    Text("Health preview").font(.headline)
                    Text(totals.health.preview).foregroundStyle(.secondary)
                }
            }
            if manager.isConnected {
                LabeledContent("Heart rate sensor", value: manager.deviceName ?? "Bluetooth")
            }
            if !data.history.isEmpty && !data.showingMachineTotals { TreadmillCharts(points: data.history, detailed: true) }
        }.font(.footnote).monospacedDigit().padding(.top)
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
            Text(workout.start.formatted()).font(.caption)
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
