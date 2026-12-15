# TM12GY observations and limitations

- December 13, 2026, macOS idle check. Two separate FTMS-filtered connections to the remembered device returned no advertisement local name. Core Bluetooth's peripheral name was TM12GY both times. Manufacturer, module model, serial and all three revisions matched across connections. The app decoder recognized 51 main packets, 51 step packets and 91 idle status frames. Main and step medians were 509–510 ms without requesting control. No motion or iPhone behavior was tested.
- Main and step packets arrived independently every 0.509 s (median), including unchanged values and while paused. The main packet carries the current incline. In one walk the grade climbed through intermediate readings over 13.5 s from the first nonzero reading to 15%, then later changed from 15 to 0 in one packet while the belt was still moving. The relationship to physical grade needs checking in both directions.
- Speed 3.86 km/h is about 2.4 mph. At this speed the reported distance increased by 16 m twice, 15 s apart, consistent with hundredths of a mile. FitShow status bytes 7–8 (little endian) simultaneously progressed from 0 to 10 to 20 at capture times 42.963 s and 58.142 s, just before FTMS changed at 43.441 s and 58.442 s. This is consistent with a counter in thousandths of a mile updated in tens. These may be two representations of one counter. One entire resumed segment integrated to approximately 52 m from speed, while FTMS ended at 32 m. Quantization alone has not been shown to explain this. Never extrapolate over a missing interval.
- The FTMS extension `01 20 xx xx 00` carries the little-endian live step count. Observed values above 255 match the FitShow count through 797. At constant speed a deliberate stride change altered measured cadence. A short empty belt trial produced one count.
- FitShow FFF0/FFF1 status starts with `02 51`. Byte 2 indicates idle (00), countdown (02), running (03) or paused (0A). On 17-byte running/paused frames, grade is byte 4, seconds are bytes 5–6 and live steps are bytes 11–12. The last two bytes are XOR over the payload excluding 02 and a terminating 03.
- One approximately 30-step walk paused at 29 steps and 39 s. On resume both live streams jumped from 29 to 58 before measured movement and ended at 146 steps, 94 s and 32 m. While paused, writing `02 52 00 52 03` to FFF2 returned `02 52 00 5E 00 14 00 05 00 75 00 01 69 03` on FFF1. Bytes 9–10 gave 117, matching 29 + (146 − 58). Raw files preserve every version. The iPhone client listens passively and does not send this query.
- Two reconnects recovered paused totals with no new FTMS pause event. FitShow supplied state 0A. Later, counters were zero after a gap of unknown cause. No pause timeout was established.

## December 13, 2026 attended Mac control test

Empty belt, one uninterrupted Bluetooth connection. FTMS accepted control, minimum speed, start, 2.89 km/h (1.8 mph), grade 1%, grade 0%, pause, resume and stop. The largest main-packet gap was 0.541 s. The following times are relative to the first response, in seconds.

| Observation | Time | Reported metres |
|---|---:|---:|
| First 2.89 km/h sample | 10.619 | 0 |
| Level distance changes | 30.119, 50.129, 70.619, 90.630, 110.640 | 16, 32, 48, 64, 80 |
| Request 1%, first 1% sample | 115.621, 116.131 | 80 |
| Next increment | 135.631 | 96 |
| Request 0%, first 0% sample | 140.641, 141.122 | 96 |
| Next increment | 160.651 | 112 |
| Pause request, zero speed, pause status | 170.641, 175.141, 175.681 | 112 |
| Resume request, first movement at 0.96 km/h | 182.132, 186.152 | 112 |
| Stop request, zero speed, stop status | 234.631, 236.642, 237.181 | 112 |

The first four complete intervals averaged 20.13 s versus 20 s for 0.01 mile at 1.8 mph. Both grade commands came about 5 s into an interval. The next increment appeared about 20 s **after the command** each time, despite unchanged reported speed. This suggests loss of fractional progress on adjustments. Test at different offsets to distinguish this from a fixed delay. The post-resume segment alone was shorter than one increment.

App decoder and workout-state replay preserved 112 m and 219 device seconds through reset, with 218 s of observed active intervals, 144.72 m speed integral and 0.20 m estimated gain. Neither source independently measures physical travel. The counter reached 27 on the empty belt and jumped to 54 on resume. Segment accounting excluded the jump but retained the 27 false counts. Do not treat this as validated step data. No HealthKit writes.

## December 13, 2026 pause versus stop at 3%

At 0.96 km/h, both pause and stop from 3% physically lowered the deck to level (observer confirmed). Neither required sending a level command. In each case the first lower speed sample (0.80 km/h) already reported 0% about 0.48 s after the request. Zero speed followed at 1.98 s and the distinct FTMS status at 2.73 s. The exact physical transition time remains unknown. Both direct 0% to 3% commands appeared as a single jump in the next measurement.

Pause (02 02, FitShow 0A) held elapsed time at 32 s. Resume continued from 32 s at minimum speed and 0% for 15 s until a new 3% request. Stop (02 01, FitShow 00) cleared the 70 s elapsed counter. Replay yielded one completed walk, 70 s active, no gaps, 18.14 m integrated versus 0 m reported and 0.36 m estimated ascent. Do not infer workout completion from zero speed or grade.

## December 13, 2026 iPhone connection diagnosis

The app reconnected to a paused unit showing eight seconds elapsed. After the automatic FFF2 workout summary request, both FTMS 2ACD and FitShow FFF1 notifications stopped. The final vendor packet was a 02 52 reply. The app timed out and reconnected, repeating the request. Removing 180D alone did not fix this. The updated app uses 1826, FFF0 and 180A and never actively queries FFF2. External heart-rate sensors remain independent. After this change, one connection delivered 52 s of continuous paused telemetry before a 22.8 s gap while the phone was locked or backgrounded. The app reconnected. A subsequent connection with the app in the foreground during verification delivered 261 main packets, 261 step packets and 506 vendor updates over 130 s, with a maximum main packet gap of 0.54 s. Locked-screen continuity remains unverified.

## Workout boundaries, steep cadence and deck lag

On a subsequent iPhone walk the first moving measurement preceded the FTMS step jump from 0 to 337. The count reached 376 by pause, doubled to 752 on resume and finished at 797. On a later restart the counter jumped from zero to 421 about 3.7 seconds into the walk. A short baseline window cannot reliably distinguish delayed carryover from real steps.

At 2.41 km/h the walker reported roughly steady rhythm while the counter rose from around 78 steps/min on level ground to over 130 at 15%. Keep received step packets for offline analysis only. The app omits treadmill steps and cadence from the dashboard and HealthKit.

The reported ramp to 15% took about three seconds. The walker estimated the deck took roughly twice as long. Estimated ascent limits upward change to 2.5 percentage points per second. This approximation does not modify the displayed reported grade, controls or raw data. No descent calibration was measured.

## December 14, 2026 overlapping app connections

Two installations observed the same walk and allocated different IDs within 3 ms. Each had its own HealthKit handoff. A separate countdown produced one 0.96 km/h packet followed 183 ms later by zero and an idle frame. This generated an additional workout and effort prompt.

During the same test, the control response to Start arrived about nine seconds after the write. FTMS had already reported countdown, and the app tore down its connection at four seconds. FitShow idle and running frames alternated while FTMS still reported zero. The trace establishes the timing but does not isolate the source of the delay. Recheck latency on a long single-client walk with continuous FTMS and FitShow notifications.

## Storage estimate

A synthetic hour of Protobuf events at two main and two step packets per second compressed to 188 kB. Adding four 17-byte FitShow notifications per second brought the total to 408 kB (28,800 packets, 2.75 MB before gzip). The simulation varied timestamps, elapsed time, distance, incline and step counts. Actual sizes depend on packet timing, other feeds and control traffic. These figures describe the final file. The private working journal is uncompressed.

[Back to Treadmill](../Treadmill.md)
