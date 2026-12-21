# C4 Level 1 — System context

[Overview](../README.md#architecture) · [Next — Containers](c4-2-containers.md)

ObsetyNC keeps copies of an Obsidian vault on the devices you enroll. You choose the server that stores the shared history. One person can be both the vault owner and the server operator.

```mermaid
flowchart TB
    accTitle: ObsetyNC system context
    accDescr: The vault owner works in Obsidian. The operator manages the sync system. BRAT optionally checks GitHub Releases.
    owner(["Vault owner"])
    admin(["Server operator"])
    host["Obsidian<br/>Desktop, iPhone or iPad"]
    sync["ObsetyNC<br/>Self-hosted vault sync"]
    github["GitHub Releases<br/>Optional distribution"]
    owner -->|Edits and reviews notes| host
    host <-->|Vault events and files| sync
    admin -->|Manages the server| sync
    host -.->|BRAT checks for updates| github
```

The central system includes the plugin and the server. Obsidian hosts the plugin on each device. The dotted line shows an optional update path. Normal sync needs no GitHub connection.

## Who can see a note?

- **Vault owner.** Each device has ordinary local files. Edits can continue offline. The plugin keeps pending work locally until it can confirm publication. On a new mobile device the [incoming file list](../README.md#first-sync-on-a-phone-or-tablet) can show names before the corresponding files arrive.
- **Server operator.** The server receives and stores file contents, compares versions and merges edits. An operator with access to the data or admin export can read notes. Use a server and operator you trust. Transport encryption ends at the server.
- **Distribution service.** GitHub supplies source and tagged releases. BRAT is an optional installer. Manual installation works with a [matching plugin build](../README.md#installing-the-plugin-in-obsidian).

## How a second device joins

1. The operator [creates a short-lived code](../README.md#enroll-a-device) for the exact device name. The device initially discovers the server key, establishes a hybrid transport channel and sends the code in a sealed enrollment claim. Keep administrator credentials on the admin side.
2. Discovery alone does not authenticate the server. The owner checks the server key independently, reviews the vault selection and approves the first sync. Enrollment alone leaves that review pending. An existing device reconnects using its saved server pin.
3. Devices exchange changes through the server. They can come online at different times. **In sync** describes this device’s verified state. A second device can still have unpublished edits.

See [Containers](c4-2-containers.md) for network and storage boundaries, [Transport](transport.md) for the protocol and [Recovery](../README.md#back-up-and-rehearse-a-restore) for the copies needed to restore a vault.
