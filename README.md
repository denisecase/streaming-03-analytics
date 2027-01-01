# streaming-03-analytics

[![API Reference](https://img.shields.io/badge/API--Utils-datafun--streaming-purple)](https://denisecase.github.io/datafun-streaming/api/)
[![EPIC Workflows](https://img.shields.io/badge/EPIC--Workflows-epic-green)](https://professional-analytics.github.io/epic/)
[![Python 3.15](https://img.shields.io/badge/python-3.15%2B-blue?logo=python)](./pyproject.toml)
[![uv managed](https://img.shields.io/badge/uv-managed-DE5FE9)](https://docs.astral.sh/uv/)
[![ty type checked](https://img.shields.io/badge/ty-type_checked-2F80ED)](https://docs.astral.sh/ty/)
[![Zensical docs](https://img.shields.io/badge/Zensical-docs-purple)](https://zensical.org/)
[![MIT](https://img.shields.io/badge/license-see%20LICENSE-yellow.svg)](./LICENSE)

> Streaming data analytics: validate and summarize messages.

Streaming analytics requires working with data in motion
and distributed, scalable systems.
This course builds capabilities through working projects.
In the age of generative AI, durable skills are grounded in real work:
setting up a professional environment,
reading and running code,
understanding the logic,
and pushing work to a shared repository.
Each project follows the structure of professional Python projects.
We learn by doing.

## First, Get Ready

Complete [Setup](https://professional-analytics.github.io/setup/)
and [Set Up Kafka](https://professional-analytics.github.io/kafka-setup/set-up-kafka/).

## This Project

This project focuses on analytics performed as messages are consumed.

The project uses Kafka to move sales messages from a producer to a consumer.
The consumer reads each message, validates required fields, computes derived values,
writes processed records to CSV, and logs running summary statistics.

This module adds validation and message-by-message analytics to the streaming workflow.

The goal is to see how each incoming message can be checked, transformed,
and summarized without waiting for a batch process.

## Working Files

You'll work with just these areas:

- **data/** - input data and generated output files
- **docs/** - the project narrative and documentation
- **src/streaming/** - producer, consumer, and supporting code
- **pyproject.toml** - update authorship & links
- **zensical.toml** - update authorship & links

## Explore This Project

Follow the
[E Workflow](https://professional-analytics.github.io/epic/)
carefully.
Use the [Kafka guide](https://professional-analytics.github.io/kafka/)
to start Kafka and manage the terminals.

Why? Because getting a Python project running your
machine requires many parts working together -
and once it runs, it makes everything else possible.

## Run the Project

Use four named terminals.
See [many terminals](https://professional-analytics.github.io/kafka/many-terminals/)
for how to open and name them.

1. **kafka** - [start Kafka](https://professional-analytics.github.io/kafka/start-kafka/) and keep it running
2. **topics** - [create the topic](https://professional-analytics.github.io/kafka/create-topic/) named `streaming-03-analytics-case`
3. **producer** - run the producer
4. **consumer** - run the consumer

On Windows, use **WSL** for **kafka** and **topics**,
and **PowerShell** for **producer** and **consumer**.

Copy `.env.example` to `.env`.
The topic name must match the name in your `.env` file.

In the **producer** terminal:

```shell
uv run python -m streaming.kafka_producer
```

In the **consumer** terminal:

```shell
uv run python -m streaming.kafka_consumer
```

The consumer finishes with:

```text
========================
Consumer executed successfully!
========================
```

A new file `project.log` will appear in the root project folder.
Commit it with your work: it is evidence that your project ran successfully.
Processed data will appear in **data/output/**.

If Kafka does not start, repeat
[Set Up Kafka](https://professional-analytics.github.io/kafka-setup/set-up-kafka/)
until starting up is reliable.
To reset Kafka storage, see
[Initialize Kafka Storage](https://professional-analytics.github.io/kafka-setup/set-up-kafka/#8-initialize-kafka-storage).
To start fresh, see [manage topics](https://professional-analytics.github.io/kafka/manage-topics/)
to delete the topic and recreate it.

For a short list of commands, see [CONTRIBUTING.md](./CONTRIBUTING.md).

## Make It Yours

To continue with the
[EPIC Workflows](https://professional-analytics.github.io/epic/),
see [Project Instructions](docs/project-instructions.md)
for a suggested technical modification and custom project ideas.

## Challenges

Challenges are expected.
Sometimes instructions may not quite match your operating system.
When issues occur, share screenshots, error messages, and details about what you tried.
Working through issues is part of implementing professional projects.

## Notes

- Use the **UP ARROW** and **DOWN ARROW** in the terminal to scroll through past commands.
- Use `CTRL+f` to find (and replace) text within a file.
- You do not need to add to or modify `tests/`. They are provided for example only.
- Many files are silent helpers. Explore as you like, but nothing is required.
- You do NOT need to understand everything; understanding builds naturally over time.

## Troubleshooting >>> or

If you see something like this in your terminal: `>>>` or `...`
You accidentally started Python interactive mode.
It happens.
Press `Ctrl+c` (both keys together) or `Ctrl+Z` then `Enter` on Windows.
