---
name: ste-writing-review
description: Reviews changed prose against Simplified Technical English (ASD-STE100). Use for comments, docstrings, Markdown, and PR descriptions.
---

# STE Writing Review

Review prose in [ASD-STE100 Simplified Technical English](https://asd-ste100.org/) style.

The goal is text that a non-native English reader understands on the first read.

## Scope

Check only prose that the change adds or changes:

- Code comments and docstrings
- Markdown files (`README`, `<module>.md`, `AGENTS.md`, skill files)
- The PR description

Do not check:

- Code identifiers, SQL, and log message keys
- Technical names (asset, table, column, library, and API names)
- Existing text that the change does not touch

This skill decides how to say a thing. The rules in `.github/copilot-instructions.md` decide what to say.

Apply both. Keep the noun-phrase form for Dagster asset docstrings.

## Length limit: 150 characters

A comment, a docstring, and a description must have 150 characters or fewer. This is a hard rule. 150 characters is about 2 lines at 79 characters.

The limit applies to:

- A code comment. One `#` block counts as one comment.
- A docstring summary and any extra docstring text.
- A `description=` value on an asset, job, schedule, or sensor.
- A list item or a table cell in a Markdown file.

The limit does not apply to:

- Headings and code fences.
- `Args:`, `Returns:`, and `Raises:` entries. Keep each entry to one line.

Count the characters with a tool. Do not estimate. If text is too long, raise a finding and write a shorter version. Use the first option that works:

1. **Cut it.** Delete words that repeat the code or state the "what".
2. **Keep the main point.** Keep the one fact that the code does not show.
3. **Move the detail.** Put the background in `<module>.md`, the PR, or the ticket.
4. **Rename.** Give the code a clearer name. Then delete the comment.

Always write out the proposed text. If the meaning does not fit, ask the author which fact to keep. Do not drop a "why" that has no other home.

Incorrect (4 lines):

```python
# The API sometimes returns the same record on two pages when new rows
# arrive while we page through the results. We keep the last copy of each
# record because the last copy has the newest values. Without this step
# the merge into Snowflake fails on duplicate keys.
```

Correct (2 lines):

```python
# New rows can move records between pages, so a record can appear twice.
# Keep the last copy: it is the newest, and the merge needs unique keys.
```

## Rules

Raise a finding, and give a rewrite, when the text breaks a rule. Each rule applies inside the length limit.

1. **Short sentences.** Use 20 words or fewer in an instruction. Use 25 words or fewer in a description.
2. **One idea.** Do not join separate ideas with `;`, "and", or "which".
3. **Short paragraphs.** Use 6 sentences or fewer. Start with the main point.
4. **Active voice.** Write "The job loads the file", not "The file is loaded".
5. **Simple tenses.** Use simple present, past, or future. Do not use "has been loading".
6. **Simple words.** Write "use", not "utilize". Write "before", not "prior to".
7. **One word, one meaning.** Do not switch between "table", "dataset", and "relation".
8. **No phrasal verbs or idioms.** Write "remove", not "strip out". Write "fail", not "blow up".
9. **No vague words.** Replace "some", "various", "etc.", and "properly" with a specific value.
10. **Keep articles.** Write "Load the file to S3", not "Load file to S3".
11. **Clear nouns.** Do not stack more than 3 nouns. Use a preposition or a shorter name.
12. **Commands.** Write instructions as imperative sentences. Use "must" for a rule and "do not" for a ban.
13. **No contractions.** Write "does not", not "doesn't". Define an abbreviation at first use.
14. **Numbered steps.** Use one action in each step. Put a warning before its step.

## Example

Incorrect (Markdown):

```markdown
The pipeline is triggered by a sensor which is polling the SFTP server on a cadence and, when new files are detected, they get uploaded to S3.
```

Correct (Markdown):

```markdown
A sensor polls the SFTP server. When it finds a new file, the job uploads the file to S3.
```

## How to report

1. List each finding with the file, the line, the rule number (or "length"), and a rewrite.
2. Mark a length finding as required. Mark all other findings as suggestions.
3. Do not suggest a rewrite that makes the text less exact or changes its meaning.
4. Do not invent facts. Use only the facts in the original text.
5. If the prose follows all the rules, report nothing.

## Limits

This skill applies the spirit of ASD-STE100. It does not check the approved-word dictionary.

It cannot say that text is STE-compliant.
