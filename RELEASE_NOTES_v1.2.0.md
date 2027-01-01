# v1.2.0 — TCP control-channel reliability

## Fixed
- Negotiate distinct RTT probe acknowledgements using `SG_RTT` probes and `SG_Ping` acknowledgements, eliminating simultaneous-probe ambiguity.
- Keep legacy RTT echo behavior for peers that do not advertise the new capability.
- Enable server-initiated liveness probes only after the client confirms support for distinct acknowledgements.
- Preserve control-channel recovery without restarting forwarded-port listeners.

## Compatibility and upgrade order
- Existing configuration files, tokens, certificates, and enrollment bundles remain compatible.
- Upgrade the server first, then its client. The new server continues using legacy RTT behavior until the client advertises the new protocol.
- Once both ends are upgraded, both peers use unambiguous probe acknowledgements.
- The Go binary version is injected from the Git tag by GoReleaser; the installer and `backhaulctl update` continue to select the latest published release.
