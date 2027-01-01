# v1.1.1 — Draft release notes

## Fixed
- Detects an unresponsive TCP control peer using server-initiated RTT probes.
- Restarts the control channel through the existing recovery supervisor after repeated unanswered probes, without restarting tunnel listeners.
- Retains compatibility with clients that initiate RTT probes; incoming probes are still answered when they are not acknowledgements to a server probe.

## Operational notes
- This is a maintenance release focused on TCP control-channel recovery.
- Existing instance configuration, enrollment bundles, certificates, and shared token remain compatible.
- Upgrade both ends to the same release where practical. Back up instance configuration and credentials before uninstalling or reinstalling.
- Validation is pending CI and a live reconnect test; do not treat this draft as a production release until those pass.
