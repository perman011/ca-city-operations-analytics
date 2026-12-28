# Working in this project

Goals, decisions and rules are in the project context:

@CONTEXT.md

## Commands

| To do this | Run |
|---|---|
| Install packages | `uv sync` |
| Add a package | `uv add <name>` |
| Check the database connection | `cd transform && uv run dbt debug` |
| Build and test everything | `cd transform && uv run dbt build` |
| Build one model and what depends on it | `cd transform && uv run dbt build --select <model>+` |

- Run dbt from inside `transform/`. The database path in `profiles.yml` is relative to that folder, so dbt can't find the database from anywhere else.
- Use `dbt-core` 1.12, the version tested in this project, not the package called `dbt`. Whether to move to dbt 2 is still open.

## Skill and agents

| Name | Use it |
|---|---|
| `add-city` skill | When adding or changing a city |
| `source-scout` agent | To check a new city's data before building anything |
| `dbt-reviewer` agent | Before committing anything in `transform/` |

## How to work here

- Suggest first, with one clear pick, and wait for a yes before building something new.
- Explain in plain words, with a real example where one helps.
- Items under "Proposed" in CONTEXT.md aren't agreed yet. Don't present them as decided.
- When a decision changes, update CONTEXT.md in the same change.
- Check a number against the city's API before writing it down.
- City APIs time out on big counts. Ask for smaller date ranges and add them up.
- Ask before committing, pushing or publishing.
