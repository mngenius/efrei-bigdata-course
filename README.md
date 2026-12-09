# Kafka & Spark in production - EFREI Bac+5

Hands-on course material: from Kafka/Spark processing to a real-life, end-to-end data project.
You will run a complete local pipeline: **simulator -> Kafka -> Spark Structured Streaming -> Delta Lake -> Postgres / alerts**.

## Course at a glance
| # | Date | Theme | You will be able to |
|---|---|---|---|
| 1 | Tue 1 Dec PM | From processing to use cases | Run the pipeline end to end and use its results in 3 ways |
| 2 | Tue 8 Dec AM | Streaming mechanics | Explain Kafka ordering and offsets, event time, watermarks and output modes |
| 3 | Tue 8 Dec PM | Storage and caches | Choose file formats, partitioning and caches |
| 4 | Wed 9 Dec AM | Lakehouse (Delta) | Build reliable Bronze / Silver / Gold tables |
| 5 | Wed 9 Dec PM | Serving the results | Dashboard, API with a cache, alert consumer |
| 6 | Wed 13 Jan AM | Reliability and operations | Exactly-once, monitoring, recovery, project clinic |
| 7 | Tue 19 Jan AM | Project demos | Present and defend your architecture |
| 8 | Tue 19 Jan PM | Individual exam | In person |

Evaluation: a team project (architecture, pipeline, consumers, reliability, demo) and an individual in-person exam. The weights will be confirmed in class. Project steps and deadlines: [section 6](#6-team-project-steps-and-deadlines).

After each session, a short summary is added to [notes/](notes/): [session 1](notes/session1.md), [session 2](notes/session2.md).

**Get notified:** on this page, click **Watch**, then **Custom**, tick **Releases**. You get one email each time a session is published (`session-1`, `session-2`, ...). Then update your files as described in section 4.

## Diagnostic quiz (session 1)
A short, **ungraded** quiz (10 questions on Kafka and Spark) at the start of session 1. It tells us what to revisit before the lab.

**Link:** https://efrei-bigdataframework2.ammateck.workers.dev

- It opens when the teacher starts it in class: before that, the page shows "not open yet".
- Use your **team name**, not your own name.
- If a class code is required, it is shown in class.
- You see your score and an explanation for each question straight after submitting. You can resubmit.
- Works on a phone or a laptop, no account needed.

## 1. Prerequisites

### Knowledge
| Topic | Minimum level |
|---|---|
| Python | Variables, functions, imports, reading a stack trace |
| SQL | SELECT, WHERE, GROUP BY, JOIN |
| Kafka | Topic, partition, key, consumer group, offset |
| Spark | DataFrame API, `readStream` / `writeStream` basics |
| Command line | Navigate folders, run commands |

Gaps are fine: session 1 starts with a short diagnostic quiz and a recap.

### Laptop
| | Minimum | Recommended |
|---|---|---|
| RAM | 8 GB (close other apps, give Docker 6 GB) | 16 GB |
| Free disk | 10 GB | 20 GB |
| CPU | 64-bit, virtualization enabled in BIOS/UEFI | 4+ cores |
| OS | Windows 10/11 64-bit, macOS, or Linux | Windows 11 with WSL 2 |

No cloud account is needed. Everything runs locally.
Not sure your laptop qualifies? Tell the teacher **before** the first class.

## 2. Setup (once, before session 1, about 30-45 minutes)
The first start downloads about 4-5 GB: do it on a good connection, not in class.

1. **Install Docker Desktop**: https://www.docker.com/products/docker-desktop/
   Windows: accept WSL 2 when asked, and restart if prompted. Free for education and personal use (check your licence on a company laptop).
2. **Give Docker 6 GB of memory**
   - Windows (WSL 2): create `%UserProfile%\.wslconfig` containing
     ```
     [wsl2]
     memory=6GB
     ```
     then run `wsl --shutdown` and start Docker Desktop again.
   - macOS: Docker Desktop, Settings, Resources, Memory 6 GB.
3. **Get this repository**
   ```
   git clone https://github.com/mngenius/efrei-bigdata-course.git
   cd efrei-bigdata-course/lab
   ```
   (or download the ZIP from GitHub and open a terminal in the `lab` folder)
4. **Check your machine**
   - Windows: `powershell -ExecutionPolicy Bypass -File tools\check_prereqs.ps1`
   - macOS / Linux: `bash tools/check_prereqs.sh`

   Fix every `[FAIL]` line before continuing. A terminal opened before installing Docker may not find it: open a new one.
5. **Download and start the stack**
   ```
   docker compose up -d --build
   docker compose ps
   ```
   `kafka`, `postgres`, `redis` and `spark` should be `healthy` (`redis` and `grafana` arrive in session 4: run `docker compose up -d --build` again after `git pull`); `kafka-init` shows `exited (0)`, which is normal.
6. **Open Jupyter**: http://localhost:8888/lab?token=efrei
   (if you see a login page, type `efrei` in the "Password or token" field)
7. **Stop until class** to save battery: `docker compose stop`. Restart with `docker compose up -d`.

Ports used on your machine: 5432 (Postgres), 8888 (Jupyter), 4040 (Spark UI), 29092 (Kafka), and from session 4: 3000 (Grafana), 6379 (Redis), 8000 (lab 5 API). Close any program using them.

## 3. During Lab 1
1. In the `lab` folder, start the data simulator:
   ```
   docker compose --profile sim up -d simulator
   ```
2. In Jupyter, open `work/lab1_student.ipynb`.
3. Run the cells **in order** with Shift+Enter. Cells marked **TODO** are yours to complete. Text cells just render.
4. Work in your team (3-4 people): one laptop runs the stack, everyone contributes.

| Step | What you build | You should see |
|---|---|---|
| 1-2 | Stack and simulator | Messages in the `clicks` topic |
| 3 | Parse JSON | Typed columns |
| 4 | Clean and deduplicate | No duplicate `event_id` |
| 5 | Silver table (Delta) | Files and a row count |
| 6 | 1-minute KPI to Postgres | Rows updating every minute |
| 7 | High-value orders to `alerts` | Messages in `alerts` |
| 8 | Spark SQL on Silver | Your first result table |

Then the team challenge, and the capstone brief at the end of the session.

### Useful commands
| Goal | Command |
|---|---|
| Spark UI | http://localhost:4040 |
| Look at the alerts topic | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alerts --from-beginning` |
| Query Postgres | `docker compose exec postgres psql -U lab -d shop -c "SELECT * FROM revenue_per_minute ORDER BY window_start DESC LIMIT 10"` |
| Restart the lab from scratch | In the notebook: `reset_lab(spark)`. To wipe everything: `docker compose down -v` |
| Stop everything | `docker compose --profile sim down` |

## 4. Updating the lab files
When the teacher announces an update (for example before session 2):

1. **Keep your work first.** In Jupyter, right-click `lab1_student.ipynb`, choose **Duplicate**, and rename the copy `my_lab1.ipynb`. (Or copy the file in your file explorer.) The update replaces `lab1_student.ipynb`.
2. **Get the new files**, with or without git:
   - **With git** (in the repository folder):
     ```
     git restore lab/notebooks/lab1_student.ipynb
     git pull
     ```
     `git restore` discards your changes to that one file, which is safe because you made a copy in step 1.
     If git still complains about other files you changed, run `git stash` first, then `git pull`.
   - **Without git**: download the ZIP again from GitHub and unzip it in a new folder. Copy your `my_lab1.ipynb` into the new `lab/notebooks/` folder if you want to keep it. Stop the old stack first (`docker compose down`, from the old `lab` folder).
3. **Rebuild the simulator** (from the `lab` folder):
   ```
   docker compose --profile sim up -d --build simulator
   docker compose up -d
   ```

## 5. Troubleshooting
| Problem | Fix |
|---|---|
| `git pull` says "local changes would be overwritten" | Follow section 4: copy your notebook, `git restore` it, then `git pull` |
| "Docker Desktop requires virtualization" | Enable Intel VT-x / AMD-V in BIOS/UEFI |
| `docker` not found | Open a new terminal (or restart the PC) after installing |
| WSL error on Windows | Run `wsl --update`, then restart Docker Desktop |
| Build is slow or hangs | Check your internet, rerun `docker compose up -d --build` |
| Containers exit with code 137 | Not enough memory: raise Docker memory (step 2) |
| Port already allocated | Another program uses it: close it |
| Jupyter shows a login page | The token is `efrei` |
| `'ellipsis' object has no attribute ...` | A TODO is still `...`: replace it with your code |
| `wait_for_...` prints "Nothing in ..." | The simulator is not running (see section 3, step 1) |
| Query fails after a restart | Use `reset_lab(spark)` and re-run from step 1 |

More detail: [lab/PREREQUISITES.md](lab/PREREQUISITES.md) and [lab/README.md](lab/README.md).

## 6. Team project (steps and deadlines)
One project per team (3-4 people). You build a real-time e-commerce pipeline on the lab stack:
**simulator -> Kafka -> Spark Structured Streaming -> storage (Delta) -> at least 3 consumers**.

### Where your project lives
Your team has **its own Git repository** (GitHub, one per team). It is separate from this course repository, which you only use for the labs and the notes. The teaching repository of the teacher is private: you never need it.

1. One member creates an empty repository (private is fine) and gives write access to every team member. Add the teacher (`mngenius`) as a collaborator.
2. Everybody clones it.
3. Copy the **`lab/` folder** of this course repository into it (docker-compose, simulator, Spark image, Postgres). Your project then starts on its own with `docker compose up -d`, without this repository.
   ```
   # Windows PowerShell, from the folder that contains both repositories
   Copy-Item efrei-bigdata-course\lab my-team-repo\lab -Recurse

   # macOS / Linux
   cp -r efrei-bigdata-course/lab my-team-repo/lab
   ```
4. Commit and push. From now on, your code and your documents live in the team repository.

### How the project grows, step by step
Each session gives you one piece. You do not start from a blank page: you reuse your lab notebooks and turn them into jobs that run on their own.

| When | Step | What you have at the end |
|---|---|---|
| Tue 8 Dec, session 3 | Choose your **main use case** (live dashboard, alerts, product API with a cache, search). Decide where each stage stores its data (lab 3 vocabulary) | A use case and a first list of stores, told to the teacher in class |
| Wed 9 Dec, session 4 | Create the team repository (above). Bronze and Silver as Delta tables (lab 4) | A repository with your first Spark job |
| Wed 9 Dec, session 5 | First consumers: dashboard, API with a cache, alert consumer (lab 5). The teacher gives the grading rubric and the milestones | Your use case has at least one consumer |
| 10 - 20 Dec | Turn your notebook code into Spark scripts in `process/`. Draw the architecture | **M1, Sun 20 Dec**: 1-page architecture diagram in `docs/` + Bronze and Silver running from the repository. Tag `m1-<team-name>` |
| 21 Dec - 9 Jan | Build and polish at least 3 consumers. Write the README | **M2, Sat 9 Jan**: at least 3 consumers working + a `README.md` that explains how to run everything. Tag `m2-<team-name>` |
| Wed 13 Jan, session 6 | Reliability: crash and recovery drill on your project, add monitoring. Project clinic (about 5 minutes per team) | A project you can kill, restart and show |
| 14 - 18 Jan | Write the 2-page architecture document. Clean start test. Freeze | The tag `freeze-<team-name>`, see **The freeze** below |
| Tue 19 Jan, session 7 | **Demo**: 10 minutes of demo + 5 minutes of questions | A live demo of the frozen version |

M1 and M2 are **delivered by each team, in your repository, as you progress**: when a milestone is ready, tag it and push the tag (see "Delivering a milestone" below). The teacher checks it from the repository and gives short written feedback. Do not wait for the freeze to find problems.

### Delivering a milestone
Your team has a **team name** (the one you used for the quiz). In the tags below, write it in lowercase with dashes instead of spaces and no accents, for example `team-rocket`.

| Delivery | Tag to push | Deadline |
|---|---|---|
| M1 | `m1-<team-name>` | Sun 20 Dec |
| M2 | `m2-<team-name>` | Sat 9 Jan |
| Freeze (final) | `freeze-<team-name>` | Mon 18 Jan, 23:59 |

```
git checkout main
git pull
git tag -a m1-team-rocket -m "M1"
git push origin m1-team-rocket
```

### What your project must show
- A **stated use case**: who uses the result, how fresh it must be, and what the stakes are.
- **Storage choices that you can justify**: which store for each stage, which format (Parquet or Delta, not JSON), how the data is partitioned, how long it is kept, and how you avoid small files.
- **Late and duplicate events handled on purpose**: your watermark delay and your dedup key, with the reason for your choice.
- **Reliability**: you can kill and restart the streaming job without losing or duplicating results (checkpoint, idempotent sink). You can show it.
- **At least 3 consumers** of your data. Examples: a dashboard, a SQL view, an API with a cache, an alert consumer on a Kafka topic.
- **Monitoring**: how you see lag, batch duration and state size (Spark UI, logs or a small dashboard).

### Suggested repository layout
```
README.md        what it is, how to start it, how to run the demo
docs/            architecture diagram (M1) and the 2-page architecture document (freeze)
lab/             copied from the course repository: docker-compose.yml, simulator, spark, postgres
process/         Spark jobs (Bronze, Silver, Gold)
serve/           consumers: dashboard, API, alerts
```
The teacher must be able to clone your repository, follow your README, and see it work on a laptop (Docker only, nothing else to install).

### The 2-page architecture document (freeze)
1. The use case and the guarantees you chose (latency, freshness, at-least-once or exactly-once).
2. A diagram of the whole pipeline.
3. Your choices and why: stores, formats, partitioning, retention, watermark delay, output modes.
4. How you handle failures: restart, duplicates, late data, bad messages.
5. What you would change at 100 times the volume.

### How it is assessed
| Criterion | Weight |
|---|---|
| Architecture and choices | 25% |
| Pipeline correctness | 25% |
| Consumers | 20% |
| Reliability and monitoring | 15% |
| Demo and documentation | 15% |

The project is the team part of the module; a separate individual in-person exam comes on Tue 19 Jan (afternoon). The final weights are confirmed in class. Your individual mark can differ from the team mark: the teacher reads the **git history** and a short **peer evaluation**. So every member commits their own work regularly, with a clear message.

### The freeze (Mon 18 Jan, 23:59)
The freeze fixes the version that is graded and demonstrated. The deadline is the end of Monday 18 January (midnight). Before it:
1. The 2-page architecture document is in `docs/`.
2. You tested from a clean start: `docker compose down -v`, then only what your README says.
3. `main` contains the final version. Tag it with `freeze-` followed by your team name, and push the tag:
   ```
   git checkout main
   git pull
   git tag -a freeze-team-rocket -m "Final version"
   git push origin freeze-team-rocket
   ```
4. Check on GitHub that the tag exists and points to the right commit.

After the deadline, do not move or delete the tag. The demo on Tue 19 Jan runs from your `freeze-<team-name>` tag: what is not in it does not exist for the grading.

### Rules and tips
- Commit small and often, from your own account. Do not share one account.
- Never commit passwords or tokens other than the local lab ones.
- Work on a branch and merge into `main`, so that `main` always runs.
- Test from a clean start (`docker compose down -v`, then follow your README) before M1, M2 and the freeze.
- Stuck? Ask in class, or on the office hour announced by the teacher.

## Repository layout
```
notes/                 short summary of each session
lab/
  docker-compose.yml   Kafka (KRaft), Postgres, Redis, Grafana, Spark + Jupyter, simulator
  notebooks/           lab1_student.ipynb and helper functions
  simulator/           clickstream generator (duplicates, late and malformed events on purpose)
  spark/               Spark + Delta + Kafka image
  postgres/            KPI table
  tools/               machine check scripts
```

The passwords and the Jupyter token in this repository are for your local lab only. Never reuse them anywhere else.
