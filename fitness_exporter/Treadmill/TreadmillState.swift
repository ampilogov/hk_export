import Foundation

struct TreadmillState {
    enum Phase: String {
        case unknown = "Waiting for data"
        case idle = "Ready"
        case countdown = "Starting"
        case walking = "Walking"
        case coasting = "Waiting for status"
        case paused = "Paused"
    }

    var phase: Phase = .unknown
    private var cancellingStart = false
    var walk: TreadmillWalk?
    var completed: TreadmillWalk?
    // A connection can preview the machine without owning a recording.
    private var requestedID: UUID?
    var recordingID: UUID? { walk?.id ?? requestedID }
    var requiresManualEnd: Bool { walk?.requiresManualEnd == true }

    mutating func beginRecording(id: UUID) {
        guard recordingID == nil else { return }
        self = TreadmillState()
        requestedID = id
        phase = .countdown
    }

    var reading: TreadmillReading?
    var lastSpeedTarget: Double?
    var lastGradeTarget: Double?
    private var speedRequestedAt: Double?
    private var gradeRequestedAt: Double?
    var adjustingSpeed: Bool { speedRequestedAt != nil }
    var adjustingGrade: Bool { gradeRequestedAt != nil }
    var history: [TreadmillPoint] = []
    private var halt: TreadmillPacket?
    var halting: Bool { halt != nil }
    private var segment = 0
    private var countdownSince: Double?
    // The recorder receives the original bytes before this UI-only filter.
    // FitShow idle/running can alternate during motion. Only use it to resolve
    // a stationary machine whose FTMS status is unknown.
    func livePacket(_ service: String, _ id: String, _ bytes: Data) -> TreadmillPacket? {
        if service == "1826" && (id == "2ACD" || id == "2ADA") ||
            service == "FFF0" && id == "FFF1" && reading?.speed == 0 && (phase == .coasting || phase == .unknown) {
            return TreadmillPacket.decode(id, bytes)
        }
        return nil
    }

    private var firstMotion: (packet: TreadmillPacket, time: Double, date: Date)?
    private var stableSince: Double?
    private var pauseRequest: TreadmillSettingsSnapshot?
    private var chartStride = 1
    private var chartSamples = 0

    mutating func commandFailed(_ command: TreadmillCommand) {
        switch command {
        case .pause: pauseRequest = nil
        case .speed:
            speedRequestedAt = nil
            lastSpeedTarget = nil
        case .incline:
            gradeRequestedAt = nil
            lastGradeTarget = nil
        default: break
        }
    }

    mutating func requested(_ command: TreadmillCommand, at time: Double) {
        if requestedID != nil && command == .stop { cancellingStart = true }
        switch command {
        case .speed(let value):
            lastSpeedTarget = value
            speedRequestedAt = time
        case .incline(let value):
            lastGradeTarget = value
            gradeRequestedAt = time
        default:
            pauseRequest = command == .pause ? walk?.settled : nil
            speedRequestedAt = nil
            gradeRequestedAt = nil
        }
    }

    mutating func interrupted() {
        walk?.estimatedGrade = nil
        pauseRequest = nil
        if reading != nil, walk != nil {
            walk?.gaps += 1
            walk?.partial = true
        }
        phase = .unknown
        stableSince = nil
        reading = nil
        firstMotion = nil
        countdownSince = nil
        halt = nil
        speedRequestedAt = nil
        gradeRequestedAt = nil
        lastSpeedTarget = nil
        lastGradeTarget = nil
        segment += 1
    }

    // The last point follows the live reading. Compact older history progressively
    // instead of evicting the beginning of the walk or growing without bound.
    private mutating func appendPoint(_ point: TreadmillPoint) {
        if chartSamples > 1, (chartSamples - 1) % chartStride != 0 { history.removeLast() }
        history.append(point)
        if history.count > 1200 {
            history = stride(from: 0, to: history.count, by: 2).map { history[$0] }
            chartStride *= 2
        }
        chartSamples += 1
    }

    mutating func accept(_ packet: TreadmillPacket, time: Double, date: Date) {
        guard !requiresManualEnd else { return }
        if case let .measurement(speed, grade, distance, elapsed, _) = packet {
            // A stop may have been missed during a disconnect. Never merge a
            // different machine session into the checkpoint or infer a stop time.
            if let walk, reading == nil, speed > 0 || halt != .stopped {
                let meters = walk.distance ?? 0
                if (elapsed ?? walk.elapsed) < walk.elapsed || (distance ?? meters) < meters {
                    self.walk?.requiresManualEnd = true
                    return
                }
                // Keep waiting for comparable counters. The raw packet is already on file.
                if (walk.elapsed > 0 && elapsed == nil) || (meters > 0 && distance == nil) { return }
            }
            // The countdown can report target speed for several seconds.
            // Keep only the preceding moving sample until the machine clock advances.
            if requestedID != nil, speed > 0 {
                if !cancellingStart, !halting, let first = firstMotion, time > first.time, time - first.time <= 2,
                   countdownSince == nil || elapsed != 0 {
                    reading = nil
                    apply(first.packet, time: first.time, date: first.date)
                } else {
                    firstMotion = halting || cancellingStart ? nil : (packet, time, date)
                    phase = .countdown
                    reading = TreadmillReading(time: time, date: date, speed: speed, grade: grade)
                    return
                }
            }
            firstMotion = nil
        }
        apply(packet, time: time, date: date)
    }

    private mutating func apply(_ packet: TreadmillPacket, time: Double, date: Date) {
        switch packet {
        case .targetSpeed(let value):
            if abs(value - (lastSpeedTarget ?? 0)) > 0.02 { speedRequestedAt = nil }
            lastSpeedTarget = value
        case .targetGrade(let value):
            if lastGradeTarget != value { gradeRequestedAt = nil }
            lastGradeTarget = value
        case .countdown:
            guard phase != .walking, halt != .stopped, requestedID == nil || !halting else { return }
            firstMotion = nil
            phase = .countdown
            countdownSince = countdownSince ?? time
            halt = nil
        case .paused:
            guard halt != .stopped else { return }
            firstMotion = nil
            countdownSince = nil
            speedRequestedAt = nil
            gradeRequestedAt = nil
            if halt != .paused {
                // Never silently issue a speed or incline command on resume.
                let prior = pauseRequest ?? walk?.settled
                pauseRequest = nil
                walk?.beforePause = prior
                lastSpeedTarget = nil
                lastGradeTarget = nil
                stableSince = nil
            }
            halt = .paused
            if reading?.speed == 0 { pause() }
        case .stopped:
            firstMotion = nil
            halt = .stopped
            if reading?.speed == 0 { finish() }
        case let .measurement(speed, grade, distance, elapsed, ascent):
            let current = TreadmillReading(time: time, date: date, speed: speed, grade: grade)
            if let t = speedRequestedAt, time - t > 8 || abs(speed - (lastSpeedTarget ?? 0)) < 0.05 {
                speedRequestedAt = nil
            }
            if let t = gradeRequestedAt, time - t > 20 || grade == lastGradeTarget {
                gradeRequestedAt = nil
            }
            let previous = reading
            reading = current
            let spacing = previous.map { time - $0.time }
            if speed > 0 {
                countdownSince = nil
                if let id = requestedID {
                    requestedID = nil
                    var new = TreadmillWalk(id: id, start: date)
                    new.partial = (elapsed ?? 0) > 2 || (distance ?? 0) > 0
                    walk = new
                } else if phase != .walking {
                    walk?.settled = nil
                }
                if phase != .walking, halt != .stopped { halt = nil }
                // Keep the last steady settings through deceleration, including remote pauses.
                if previous?.speed != speed || previous?.grade != grade || (spacing ?? 0) > 2 || stableSince == nil {
                    stableSince = time
                }
                if let stableSince, time - stableSince >= 1, !halting, let grade {
                    walk?.settled = TreadmillSettingsSnapshot(speed: speed, grade: grade)
                }
                phase = .walking
            }
            if let previous {
                walk?.integrate(from: previous, to: current)
                if time - previous.time > 2 {
                    segment += 1
                }
            }
            walk?.observe(distance: distance, elapsed: elapsed, ascent: ascent, grade: grade)
            if speed == 0 {
                stableSince = nil
                if halt == .stopped { finish() }
                else if halt == .paused { pause() }
                else if phase != .countdown || time - (countdownSince ?? time) > 10 {
                    countdownSince = nil
                    if walk != nil { phase = .coasting }
                    else if elapsed == 0 && distance == 0 { phase = .idle }
                    else { phase = .unknown }
                }
            }
            if let walk {
                appendPoint(.init(id: time, speed: speed, incline: grade, estimatedGrade: walk.estimatedGrade ?? grade,
                                     distance: walk.distance.map(Double.init), integrated: walk.integrated,
                                     ascent: walk.ascent.map(Double.init), climb: walk.climb,
                                     distanceClimb: walk.distanceClimb, targetSpeed: lastSpeedTarget,
                                     targetGrade: lastGradeTarget, spacing: spacing, segment: segment))
            }
        }
    }

    private mutating func pause() {
        phase = .paused
        // A remote pause before confirmed motion cancels startup. A queued
        // Finish still needs a stop response, even if pause arrives first.
        if !cancellingStart { requestedID = nil }
    }

    mutating func endRecording() {
        finish()
        phase = .unknown
    }

    private mutating func finish() {
        requestedID = nil
        halt = nil
        countdownSince = nil
        walk?.estimatedGrade = nil
        pauseRequest = nil
        if let walk { completed = walk }
        stableSince = nil
        walk = nil
        phase = .idle
        speedRequestedAt = nil
        gradeRequestedAt = nil
        lastSpeedTarget = nil
        lastGradeTarget = nil
    }
}
