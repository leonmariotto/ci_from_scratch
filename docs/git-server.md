# Git Server

- OpenSSH with git-shell.
- A `post-receive` hook to trigger pipelines using orchestrator API.

`post-receive` run after push, therefore a pipeline failre can't undo the push.
Check out **https://git-scm.com/docs/githooks**  documentation.

Git hook cant reach -> record event

## Open questions

- Where live the stored repository ?
- I need a fixed domain name for this git server, to setup on the host ?
