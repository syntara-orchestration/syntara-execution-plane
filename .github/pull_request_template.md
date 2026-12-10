## Description

Briefly describe what this pull request does and why it's needed.

## Type of Change

- [ ] Bug fix (non-breaking change which fixes an issue)
- [ ] New feature (non-breaking change which adds functionality)
- [ ] Breaking change (fix or feature that would cause existing functionality not to work as expected)
- [ ] Documentation update
- [ ] Code refactoring (no functional changes)
- [ ] Performance improvement
- [ ] Test coverage improvement
- [ ] CI / automation change

## Changes Made

- [ ] List the specific changes made
- [ ] Include any new dependencies or configuration changes

## Out of Scope

<!-- What this PR intentionally does NOT include, to set reviewer expectations -->

## Related Issues

Fixes #(issue number)
Closes #(issue number)
Related to #(issue number)

If this PR addresses a Jira work item, reference its key here in the PR
description (for example, `Related to AAP-12345`). Use the plain key only, not
a Jira URL.

## How to Test

<!-- Describe the exact commands and expected results. For example:
1. Run `make install`
2. Run `make test`
3. Confirm that a specific workflow succeeds
-->

## Execution Plane Checklist

- [ ] I have run `make install` and the project setup completes
- [ ] I have run `make test` and all applicable tests pass
- [ ] I have run `make lint` and code passes all checks
- [ ] I have run `make format` and formatting is unchanged
- [ ] I have run `make typecheck` and all types are correct
- [ ] I have added tests for new functionality
- [ ] Database migrations are included if the schema changed
- [ ] OpenAPI changes are committed and breaking changes are approved or avoided
- [ ] No sensitive information (keys, passwords, tokens, certificates, etc.) is included
- [ ] Configuration and deployment changes are documented

## Additional Notes

<!-- Add any other context, concerns, or operational impact for reviewers -->
