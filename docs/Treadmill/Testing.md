# Attended acceptance tests

1. Verify the selected unit, physical remote and safety controls before motion. With the operator present, check start, pause, resume and stop independently from both controllers. Check measured state after commands and remote overrides. Confirm that reconnect never restarts motion.
2. Record a long constant-speed interval at each of two comfortable settings. Compare the console with FTMS, the speed integral and timestamps at every distance transition. Check acceleration and braking separately. Observe actual incline during upward and downward transitions. Cross 255 steps and repeat pause/resume twice.
3. Test screen lock, a link interruption, recovery after app termination and simultaneous Polar use on iPhone. Check alerts, partial coverage, final file decoding and offline queue retry against the backend.
4. For an actual walk, compare the summary with the console. Before rating, verify one indoor walk, distance samples and elevation metadata with no treadmill step samples. Relaunch, rate the walk and verify the effort relationship on the same workout.
5. With both builds installed, verify that opening either leaves treadmill Bluetooth off. Check that preview, cancellation and a remote-only start create no new recordings, prompts or Health entries. Use production alone for a long walk. Verify that Finish releases the connection and permits sleep. Check command delivery, FTMS responses and measurements before and after 25 minutes and again after an idle period. Verify a single workout ID, one effort prompt and no control timeouts.
6. Check Live feeds during the walk for 2ACD, 2ADA, 2AD9, 2AD3 and FFF1. Compare the initial feed list and subsequent subscription events with raw packet counts after reconnect. Verify that a stale vendor idle frame cannot end a pause.

[Back to Treadmill](../Treadmill.md)
