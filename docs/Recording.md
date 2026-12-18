# SensorBag recording

The recorder keeps one Bluetooth subscription through every file change. It saves ordinary SensorBag v1 files in `continuous` about every five minutes. When the ten-second undo countdown expires, it closes the ordinary file and starts a single test file. Warmup, lying, the stand prompt, standing and cooldown stay together even across a five-minute boundary. Completion or cancellation closes the file in `orthostatic` and restarts the ordinary file timer. Stop and sensor interruptions end any active test.

## Delivery and recovery

Select both folders for automatic upload. Each packet belongs to one file. A test file has a `-test.bin` suffix so the HealthKit importer can distinguish it from older orthostatic files. Keep that suffix when restoring files.

At the stand prompt the app checkpoints the open test before sending the lying RR packets to HealthKit. If standing is still unconfirmed after five minutes, the app records a cancellation and closes the test file. It derives the HealthKit sync identifier from those packets alone. The finished file uses the same identifier to check for a previous write. The lying series carries `com.artemz.fitness_exporter.hrv.protocol` = `orthostatic` and `com.artemz.fitness_exporter.hrv.stage` = `laying`. The five-minute hold starts at the prompt and ends early on explicit Stop. After the hold, the file import covers heart rate and all RR intervals, including warmup and standing. An interrupted test without a stand prompt exports all RR as ordinary data. Older orthostatic files keep their original trimmed lying export.

The writer atomically checkpoints the active file every 15 seconds in `.continuous-pending`. A completed file moves to its destination once. After relaunch, a checkpoint that begins with `preLaying` returns to `orthostatic`. Pending markers allow HealthKit retries independently of folder upload selection.

Start remembers the chosen sensor. On relaunch, the recorder subscribes before connecting to that sensor. The stream monitor starts at connection, even when only some streams produce samples. It first retries silent streams individually and requests a Polar reconnect after 30 seconds of unsuccessful recovery.

Recovery leaves unreadable checkpoints and files in place and continues with the remaining files. Failed HealthKit imports share one retry timer with a delay that grows from one to fifteen minutes. Fresh files can still be written while retries wait.

The last moments since a successful checkpoint and the time while the process was terminated may be missing. Stop and final save failures turn off automatic resume.

## Analysis

Read the type 5 stage events in each test file in recording order. A complete sequence is `preLaying`, `laying`, `waitingForStanding`, `standing`, `cooldown`, `done`. An aborted test ends with `cancelled`. The summary counts beat end times from each stage start up to but excluding the next marker. Work backwards from each packet’s arrival time by the RR durations.

[Source](../fitness_exporter/Recording/) · [ContinuousRecorder.swift](../fitness_exporter/Recording/ContinuousRecorder.swift)
