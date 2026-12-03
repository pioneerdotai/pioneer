# Contributing to Pioneer

We have limited resources to review and maintain changes, so keep each contribution focused. Start with an issue for a bug or a discussion for a new feature. If you’re implementing a fix or an agreed feature, set up Pioneer locally and follow the pull request steps below.

## Report a bug

Search [GitHub Issues](https://github.com/pioneerdotai/pioneer/issues) to see if someone has already reported it. If they have, add anything that helps reproduce it. Otherwise, open an issue and describe what you did, what you expected, and what happened. Include your Pioneer version and platform so we can try it on a similar setup. If logs help explain the problem, share the relevant lines and remove credentials and private information first.

If you’re unsure how something is supposed to work, check the [User Guide](https://docs.getpioneer.dev) or ask in [Q&A](https://github.com/pioneerdotai/pioneer/discussions/categories/q-a).

## Propose a feature

Open a discussion in the [Ideas category of GitHub Discussions](https://github.com/pioneerdotai/pioneer/discussions/categories/ideas). Tell us what you’re trying to do in Pioneer, where you get stuck, and what would make it easier. A real example from your work gives us something concrete to discuss.

Agree on the approach with the maintainers before starting implementation. If the agreed work needs its own tracker, open an issue and link it to the discussion.

## Run Pioneer from source

The [development setup guide](https://docs.getpioneer.dev/contributing#run-pioneer-locally) shows how to set up a development database and run Gateway and Desktop from the same checkout. If you’re looking for the right place to make a change, start with the [architecture overview](https://docs.getpioneer.dev/architecture/overview) to see how Gateway, the clients and storage fit together. Before editing, read [AGENTS.md](./AGENTS.md) and any instructions in the crates you’ll touch.

## Open a pull request

Start your branch from `main` and keep the pull request focused on one change. Link to the bug report or the agreed proposal in Ideas. If there’s a tracking issue for the feature, link to it too. In the description, explain what changes for the user and how a reviewer can verify it. For a visible change, a screenshot or short recording can show what to look for.

Run the formatter and the checks that cover your change using the [development guide](https://docs.getpioneer.dev/contributing#code-style-and-checks). List what you ran in the pull request and mention any relevant checks you couldn’t run. Update the documentation if the change affects how people use Pioneer. If you change a protocol type, regenerate its schemas and include them in the same pull request.
