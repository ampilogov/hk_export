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
    var walk: TreadmillWalk?
    var completed: TreadmillWalk?
    var observedElapsed: Int?
    var observedDistance: Int?
    var observedAscent: Int?
    var showingMachineTotals: Bool {
        walk == nil && (phase == .paused || phase == .countdown || (phase == .unknown && reading != nil))
    }
    var reading: TreadmillReading?
    var lastSpeedTarget: Double?
    var lastGradeTarget: Double?
    private var speedRequestedAt: Double?
    private var gradeRequestedAt: Double?
    var adjustingSpeed: Bool { speedRequestedAt != nil }
    var adjustingGrade: Bool { gradeRequestedAt != nil }
    var history: [TreadmillPoint] = []
    var stopSeen = false
    private var pauseSeen = false
    var halting: Bool { stopSeen || pauseSeen }
    private var segment = 0
    private var suspectRestart: (packet: TreadmillPacket, reading: TreadmillReading)?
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
        suspectRestart = nil
        stopSeen = false
        pauseSeen = false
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

    /// Return a displaced walk when a stop and restart occurred while disconnected.
    /// A pause preserves both counters. Require two moving packets with both counters
    /// below the checkpoint before splitting, since a single packet can be stale.
    @discardableResult
    mutating func accept(_ packet: TreadmillPacket, time: Double, date: Date) -> TreadmillWalk? {
        var displaced: TreadmillWalk?
        if case let .measurement(speed, grade, distance, elapsed, _) = packet {
            let candidate = suspectRestart
            suspectRestart = nil
            if let prior = walk, speed > 0, reading == nil || candidate != nil,
               let distance, let oldDistance = prior.distance, distance < oldDistance,
               let elapsed, elapsed < prior.elapsed {
                if let candidate {
                    displaced = prior
                    self = TreadmillState()
                    apply(candidate.packet, time: candidate.reading.time, date: candidate.reading.date)
                } else {
                    let sample = TreadmillReading(time: time, date: date, speed: speed, grade: grade)
                    suspectRestart = (packet, sample)
                    reading = sample
                    phase = .walking
                    return nil
                }
            } else if candidate != nil {
                // Discard the unconfirmed reading without integrating a phantom interval.
                reading = nil
            }
        }
        apply(packet, time: time, date: date)
        if walk == nil { suspectRestart = nil }
        return displaced
    }

    private mutating func apply(_ packet: TreadmillPacket, time: Double, date: Date) {
        switch packet {
        case .targetSpeed(let value):
            if abs(value - (lastSpeedTarget ?? 0)) > 0.02 { speedRequestedAt = nil }
            lastSpeedTarget = value
        case .targetGrade(let value):
            if lastGradeTarget != value { gradeRequestedAt = nil }
            lastGradeTarget = value
        case .steps, .runningSteps, .summary:
            // The recorder already captured these bytes. They are not workout measurements.
            return
        case .countdown:
            guard phase != .walking else { return }
            if walk == nil {
                completed = nil
                history.removeAll(keepingCapacity: true)
                observedElapsed = nil
                observedDistance = nil
                observedAscent = nil
            }
            phase = .countdown
            stopSeen = false
            pauseSeen = false
        case .paused, .vendorPause:
            stopSeen = false
            speedRequestedAt = nil
            gradeRequestedAt = nil
            if !pauseSeen {
                // Never silently issue a speed or incline command on resume.
                let prior = pauseRequest ?? walk?.settled
                pauseRequest = nil
                walk?.beforePause = prior
                lastSpeedTarget = nil
                lastGradeTarget = nil
                stableSince = nil
            }
            pauseSeen = true
            if reading?.speed == 0 {
                phase = .paused
            }
        case .stopped:
            stopSeen = true
            pauseSeen = false
            if reading?.speed == 0 { finish() }
        case let .measurement(speed, grade, distance, elapsed, ascent):
            observedElapsed = elapsed
            observedDistance = distance
            observedAscent = ascent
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
                if walk == nil {
                    var new = TreadmillWalk(start: date)
                    new.partial = (elapsed ?? 0) > 2 || (distance ?? 0) > 0
                    chartSamples = 0
                    chartStride = 1
                    walk = new
                    completed = nil
                    history.removeAll(keepingCapacity: true)
                } else if phase != .walking {
                    walk?.settled = nil
                }
                if phase != .walking {
                    pauseSeen = false
                    stopSeen = false
                }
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
                if stopSeen { finish() }
                else if pauseSeen { phase = .paused }
                else if phase != .countdown {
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

    mutating func closeInterruptedWalk() {
        guard reading == nil, walk != nil else { return }
        finish()
        phase = .unknown
    }

    private mutating func finish() {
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
