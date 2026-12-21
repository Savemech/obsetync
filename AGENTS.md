# Working on ObsetyNC

## Preserve the user's existing setup

Before changing defaults or existing user-visible behavior, check how the
project and the deployed installation actually work. Treat differences from a
template or upstream default as intentional until the user says otherwise.

1. Explain the current behavior, the proposed change, where it would apply,
   and what the user or other devices would have to do afterward.
2. Ask the user to choose before changing an existing setting, workflow,
   endpoint, port, network binding, access policy, authentication requirement,
   enrollment flow, compatibility policy, or deployment behavior. Wait for an
   explicit answer. Silence is not approval.
3. Keep the existing behavior while a decision is pending. Do not start a
   tunnel, add a proxy, or introduce other workarounds without asking first.
   This also applies to security hardening and changes bundled in a release.
4. Apply decisions the user has already made without asking again. Keep
   implementation, publishing a release, and changing a live installation
   separate unless the user has authorized them together.
5. After an approved change, verify the actual service and the user's access
   path. Distinguish files on disk from the running version.

Keep deployment addresses, credentials and personal information out of
tracked files and public logs.
