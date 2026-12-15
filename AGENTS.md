# Repository Guidelines

## Project Structure

- `src/main/java/build/buildfarm/` contains the server, worker, Redis backplane, and content-addressable storage (CAS). `src/main/java/persistent/` contains persistent worker support.
- `src/main/protobuf/` contains protocol definitions, and `src/main/native/` contains native helpers. Java tests mirror the production packages under `src/test/java/`.
- `examples/` holds sample configurations. Deployment files live under `container/` and `kubernetes/`. The documentation site lives under `_site/`, with pages in `_site/docs/` and assets in `_site/assets/`.

## Build and Run

Use Bazelisk to select the Bazel version pinned in `.bazelversion`. The build uses Java 21 as configured in `.bazelrc`.

- `bazelisk build --build_tag_filters=-container //...` builds the non-container targets.
- `bazelisk test --test_tag_filters=-integration,-redis,-container //...` runs the unit tests with the presubmit tag filters.
- Run `./run_server` and `./run_worker` in separate terminals to start a local server and worker. Both scripts use Docker for Redis and default to `examples/config.minimal.yml`.

## Coding Style

Use Google Java Format with two-space indentation. Use `UpperCamelCase` for Java classes and `lowerCamelCase` for methods and variables. Use two-space indentation in YAML and Buildifier for Bazel files. Run `pre-commit install` to enable the repository hooks or `pre-commit run --all-files` to check the full tree. Presubmit runs Checkstyle and `.bazelci/static_analyze.sh` (PMD and duplication checks).

## Testing

Use JUnit 4 for Java tests and Mockito where needed. Name test classes `*Test.java` and add them to the corresponding Bazel test target. For example, run `bazelisk test //src/test/java/build/buildfarm/common/config:tests` for configuration tests. Presubmit uses `generate_coverage.sh` to enforce 40% line and function coverage.

## Configuration and Metrics Documentation

Whenever you change a Java class under `src/main/java/build/buildfarm/common/config/`, update the corresponding section of [`_site/docs/configuration/configuration.md`](_site/docs/configuration/configuration.md) in the same pull request. Keep option names, defaults, accepted values, behavior, and YAML examples in sync with the code. Update any other Markdown pages that document the affected settings.

When you add or change a metric, update [`_site/docs/metrics/metrics.md`](_site/docs/metrics/metrics.md) in the same pull request. Document what it measures and how often it updates. Tie background collectors to their owner's lifecycle and bound the wait during shutdown.

## Dependencies and CI

- After changing Maven dependencies in `MODULE.bazel`, run `REPIN=1 bazelisk run @buildfarm_maven//:pin` and include the updated `maven_install.json`.
- Keep `_site/Gemfile.lock` in sync with `_site/Gemfile`. Validate Jekyll dependency changes with a frozen install and a production build.
- Run required GitHub Actions checks on `merge_group`. Reserve merge-queue runs for validation.

## Commits and Pull Requests

Sign commits and use short, imperative subjects. Recent commits often use prefixes such as `fix:` and `feat(metrics):`. Submit changes through a GitHub pull request for review.

Write detailed commit bodies and pull request descriptions. State what changed, why the change was necessary, and what effect it has. Describe the impact on users, operators, or affected components where relevant. In the pull request, list the checks you ran and link the related issue when one exists.

Prefer ASD-STE100 (Simplified Technical English) style. Use short sentences, active voice, and one main idea per sentence. [ASD-STE100 guidance](https://www.asd-ste100.org/STE_faq.html)
