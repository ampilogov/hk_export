# Heart rate variability

Connect a sensor on the HRV tab and tap **Start Recording** once. Dark red means recording is off or a required stream is missing. The recorder keeps saving available streams while it tries to recover the missing ones. The normal background returns when all required streams are healthy. The graphs keep 15 minutes of recent signal history. **Stop** asks for confirmation and turns off automatic resume.

## Orthostatic test

1. Tap **Start Orthostatic Test**. The sliders next to it set warmup, lying and standing times. The button requires all sensor streams. Cancel during the ten-second countdown to leave no markers. When warmup starts, the app requests one incremental HealthKit export unless a manual export was already running.
2. At the stand prompt, the app saves a checkpoint and then sends the lying RR series to HealthKit. Tap **Start Standing** within five minutes. Otherwise the app cancels the test and continues ordinary recording. A zero standing duration skips the prompt.
3. When **Lying RR ready in HealthKit** appears, import the latest heartbeat series in the other app. This app holds ordinary series until five minutes after the prompt. The remaining RR intervals, including standing, are saved after the hold once the test file closes. Stopping continuous recording explicitly releases them sooner. A new lying test can replace the previous one.

Leaving the tab, cancelling or completing a test keeps the recording running. Cancelling after the prompt retains the lying series. A sensor interruption cancels the test and lets the recorder recover. The comparison uses the RR intervals in the two measured stages.

## Files and uploads

Ordinary recordings go to `continuous`. Each test that reaches warmup has one file in `orthostatic`, including any standing data. Select **both folders** in Upload to send the full recording to the backend. Each completed file queues independently.

The Export tab remains available during recording. Closing a five-minute file does not trigger an incremental HealthKit export.

[Source](../fitness_exporter/HRV/) · [HRVView.swift](../fitness_exporter/HRV/HRVView.swift)
