# Sharkninja Dagster

This is Sharkninja's central Dagster repo.
_New to Dagster? Learn what Dagster is [in Concepts](https://docs.dagster.io/concepts) or [in the hands-on Tutorials](https://docs.dagster.io/tutorial)._

## Getting started

### Option 1: Deploying it on Dagster Cloud

The easiest way to spin up your Dagster project is to use [Dagster Cloud Serverless](https://docs.dagster.io/dagster-cloud/deployment/serverless). It provides out-of-the-box CI/CD and native branching that make development and deployment easy.

Check out [Dagster Cloud](https://dagster.io/cloud) to get started.

### Option 2: Running it locally

We are currently using python3.12 or higher. You can install this with homebrew. By convention when starting work, you should create a virtual environment at the project root with this command.
'python -m venv .venv'

Install your Dagster code as a Python package. By using the `--editable` flag, pip will install in ["editable mode"](https://pip.pypa.io/en/latest/topics/local-project-installs/#editable-installs) so that as you develop, local code changes will automatically apply. Check out [Dagster Installation](https://docs.dagster.io/getting-started/install) for more information.

```bash
pip install -e ".[dev]"
```

Then, start the Dagster UI web server:

```bash
dagster dev
```

Open http://localhost:3000 with your browser to see the project.

## Upholding Code Quality

Abide by the [DRY principle](https://www.geeksforgeeks.org/software-engineering/dont-repeat-yourselfdry-in-software-development/).
To the extent reasonably possible,
reuse code from the subpackage [sharkninja.common](./sharkninja/common/);
an overview of it is in [common.md](./sharkninja/common/common.md).

Before creating a pull request,
please run the command `invoke prepare-for-pr`.
This command formats code and executes checks which the CI pipeline performs.
You can see the other available [Invoke](https://www.pyinvoke.org/) tasks
by running the command `invoke --list`.
The Invoke tasks are defined in [tasks.py](./tasks.py).

## Environment Variables

Copy the template `.env_example` at the root of the repo to create your `.env` file, then fill in the values:

```bash
cp .env_example .env
```

The value for `SNOWFLAKE_DATABASE` should be the name
of your personal development database.
The value for `SNOWFLAKE_USER` should be your SharkNinja email address.
Depending on the Dagster pipeline,
additional environment variables may be required.

See [Local development](https://docs.dagster.io/guides/dagster/using-environment-variables-and-secrets#local-development).

### Snowflake key-pair authentication

For local development, connections to Snowflake are made with
[key-pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)
rather than a password.
Generate a key pair.
Keep the encrypted private key file somewhere outside this repo
so it is never committed.

To have the
[public key assigned to your Snowflake user](https://docs.snowflake.com/en/user-guide/key-pair-auth#assign-the-public-key-to-a-snowflake-user),
[create an ITSD ticket](https://sharkninja.atlassian.net/servicedesk/customer/portal/1/group/32/create/249).
That linked ITSD form is slightly unsuited for this purpose.
In the field `Business Reason`,
state that you want the public key assigned to your Snowflake user.
It does not matter what you put into the fields
`Type of Request`, `Role name`, and `Name of data set`.
The ticket will be routed to the correct team.

Set private-key variables in your `.env` file:

| Variable | Value |
| --- | --- |
| `SNOWFLAKE_PRIVATE_KEY_PATH` | Absolute path to your private key file (for example `/Users/<you>/.snowflake/rsa_key.p8`). |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | The passphrase protecting your private key file. Can be left empty for local development if your key is unencrypted — keep the variable defined (with an empty value) rather than removing it, since some connections (e.g. Sling) reference it unconditionally. |

If you generated an unencrypted private key, you can leave
`SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` blank, or optionally prepare an encrypted
copy instead:
```
openssl pkcs8 -in rsa_key.p8 -topk8 -v2 des3 -out rsa_key_encrypted.p8
chmod 600 rsa_key_encrypted.p8
```

## Available agent skills

This repo ships agent skills for use with Claude Code and similar tools
that auto-load skills:

| Skill | Location | Use |
| --- | --- | --- |
| `dagster-expert` | [.github/skills/dagster-expert/SKILL.md](./.github/skills/dagster-expert/SKILL.md) | General Dagster/`dg` CLI guidance. Not wired for auto-discovery (its `.claude/skills/` symlink is gitignored); [AGENTS.md](./AGENTS.md) directs AGENTS.md-reading agents to always consult it before Dagster-specific work, but other tools should invoke/read it explicitly. |
| `dagster-scaffold-module` | [.agents/project-skills/dagster-scaffold-module/SKILL.md](./.agents/project-skills/dagster-scaffold-module/SKILL.md) | Scaffolds a new source module. See [New sources quickstart](#new-sources-quickstart). |
| `dagster-module-docs` | [.agents/project-skills/dagster-module-docs/SKILL.md](./.agents/project-skills/dagster-module-docs/SKILL.md) | Generates/refreshes a module's doc file. See [Documenting a module](#documenting-a-module). |
| `ste-writing-review` | [.github/skills/ste-writing-review/SKILL.md](./.github/skills/ste-writing-review/SKILL.md) | Reviews prose against Simplified Technical English (ASD-STE100). Copilot and AGENTS.md invoke this skill. |

## New sources quickstart
If you are starting a new source you can duplicate the folder sharkninja/bootstrap_project as a template.

For a source-shaped scaffold (rather than the bare template), use the `dagster-scaffold-module` agent skill at
[.agents/project-skills/dagster-scaffold-module/SKILL.md](./.agents/project-skills/dagster-scaffold-module/SKILL.md).
It generates a module wired to one of three archetypes (HTTP API, SFTP/S3 file drop, or Snowflake export to S3/SFTP/SharePoint), prompting for the source, cadence, destination, and env-var names.

In an agent that auto-loads skills (e.g. Claude Code), invoke it with a prompt like:
- "Scaffold a new dagster module for the `<X>` API."
- "Create a new pipeline that pulls from `<source>`."
- "Start a new SFTP-drop module called `<name>`."

## Documenting a module
Each module under `sharkninja/` should ship with a doc file at
`sharkninja/<module>/<module>.md` describing its assets, jobs, schedules,
Snowflake tables, and (when applicable) external API details.

To generate
or refresh that file, use the `dagster-module-docs` agent skill at
[.agents/project-skills/dagster-module-docs/SKILL.md](./.agents/project-skills/dagster-module-docs/SKILL.md).

In an agent that auto-loads skills (e.g. Claude Code), invoke it with a
prompt like:
- "Document the `<module>` module."
- "Generate a `<module>.md` for `sharkninja/<module>`."
- "Refresh the docs for `<module>` -- I just added a new asset."


## Dagster components
Reusable components for common pipeline patterns (Snowflake-to-S3 export,
SFTP export) live under [sharkninja/components/](./sharkninja/components/).
See [sharkninja/components/README.md](./sharkninja/components/README.md) for
quick-start guides, configuration references, and best practices.


## Backfilling

When launching a backfill of more than one partition,
add a tag having the key `dagster/priority` and the value `-1`:

>![Screenshot of Dagster priority tag](./images/dagster_priority.png)

This grants regular scheduled and sensor-triggered job runs
higher priority in the run queue than the backfill job runs.
See
[Customizing run queue priority](https://docs.dagster.io/deployment/execution/customizing-run-queue-priority).

Additionally,
[concurrency pools](https://docs.dagster.io/guides/operate/managing-concurrency/concurrency-pools)
can be used to prevent backfill job runs
from exceeding source system (e.g., API) rate limits.