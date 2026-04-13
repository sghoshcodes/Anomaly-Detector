# Run the project from zero (Windows-friendly)

Follow these steps **in order**. You only need **Docker Desktop** to run Kafka; everything else uses your normal Java and Node installs.

---

## Part 0 — Install these once

1. **Docker Desktop** (Windows): [https://www.docker.com/products/docker-desktop/](https://www.docker.com/products/docker-desktop/)  
   - Install it and **restart the PC** if the installer asks you to.  
   - Open **Docker Desktop** from the Start menu (not the website).  
   - **You will not always see the words “engine is running.”** That phrase was shorthand. Use this instead:

   **How to tell Docker is ready**

   - **System tray (bottom-right of the taskbar):** look for the **Docker whale** icon. If it is there and **not** stuck on “Starting…” for many minutes, Docker is usually ready.  
   - **Docker Desktop window:** the first screen is often tutorials like **“What is a container?”** / **“How do I run a container?”** — that is **normal onboarding**, not a problem. Use the **left sidebar** (e.g. **Containers**, **Images**, **Volumes**) to leave that page, or close/skip the tour if you see that option. The engine can already be running in the background.
   - You may also see **“You’re ready to go!”** or empty **Containers** / **Images** lists with **no** big red error banner. A **green** status (wording varies by version) is a good sign.  
   - **Best check — PowerShell** (this is the one that matters for our steps):

     ```powershell
     docker version
     ```

     If you see **both** “Client” and **“Server”** sections with version numbers (not an error), the engine is up. If it says *docker is not recognized*, close and reopen PowerShell after install, or sign out and back in to Windows.

   **If Docker never finishes “Starting…”**

   - In Docker Desktop: **Settings → General** — ensure **“Use the WSL 2 based engine”** is on if you use WSL2 (common on Windows 10/11).  
   - Install/update **WSL 2** and a **Linux distro** if Windows prompts you (Docker’s docs link from the error screen).  
   - Reboot again after enabling WSL.

2. **JDK 17** (e.g. Temurin / Oracle / Microsoft build of OpenJDK).

3. **Node.js 18+** (for the dashboard): [https://nodejs.org/](https://nodejs.org/)

---

## Part 1 — Start the message broker (Docker)

`docker-compose.yml` runs **Redpanda** in **Kafka-compatible** mode on **port 9092**. Your Spring app still uses normal Kafka clients; no config change needed.

1. Open **PowerShell**.

2. Go to the project folder (the one that contains `docker-compose.yml`):

   ```powershell
   cd "c:\Users\Shaunak Ghosh\Desktop\Vibecode\stream-anomaly-detector"
   ```

3. Start Kafka:

   ```powershell
   docker compose up -d
   ```

4. Check that the container is running:

   ```powershell
   docker compose ps
   ```

   You should see `stream-anomaly-kafka` (or the service name) **running**, and port **9092** published.

5. (Optional) Watch logs until Kafka is ready (look for “started” / no repeating errors):

   ```powershell
   docker compose logs -f kafka
   ```

   Press **Ctrl+C** to stop following logs (Kafka keeps running).

**If `docker compose` fails**

- Update Docker Desktop, or try: `docker-compose up -d` (older CLI).
- Ensure **no other program** is using port **9092** (another Kafka, VPN tools, etc.).
- **`not found` when pulling an image** (e.g. old `bitnami/kafka:…` tags): `git pull` this repo or re-copy the latest `docker-compose.yml`, then run `docker compose pull` and `docker compose up -d` again.
- **Stale volume from a previous broker** (weird startup errors): `docker compose down -v` (this deletes broker data), then `docker compose up -d` again.

**Stop Kafka when you are done**

```powershell
docker compose down
```

---

## Part 2 — Start the Spring Boot backend

1. **New** PowerShell window.

2. Same project folder:

   ```powershell
   cd "c:\Users\Shaunak Ghosh\Desktop\Vibecode\stream-anomaly-detector"
   ```

3. Run the app (uses **Kafka at `localhost:9092`** by default):

   ```powershell
   .\mvnw.cmd spring-boot:run
   ```

   **Portable JDK (unzipped Temurin):** if `JAVA_HOME` is still wrong in a new terminal, either open a **new** PowerShell after setting `JAVA_HOME` in Windows (see above), or run:

   ```powershell
   .\run-backend.ps1
   ```

   (`run-backend.ps1` points at the project’s JDK path — edit that file if you move the JDK.)

4. Wait until you see something like **“Started StreamAnomalyDetectorApplication”**.

5. Quick check in a browser:

   - [http://localhost:8080/api/metrics](http://localhost:8080/api/metrics)  
   You should see JSON with `totalEvents`, `totalAnomalies`, `anomalyRate`.

**If Maven says `JAVA_HOME not found` or Java is not found**

1. Install **JDK 17** (e.g. Temurin / Microsoft OpenJDK). If you **unzipped a portable JDK**, `JAVA_HOME` must be the folder that **contains** `bin\java.exe` (not the `exe` itself), for example:  
   `C:\Users\You\Downloads\OpenJDK17U-jdk_x64_windows_hotspot_17.0.18_8\jdk-17.0.18+8`

2. **This PowerShell session only** (change the path to match your machine):

   ```powershell
   $env:JAVA_HOME = "C:\path\to\jdk-17.0.18+8"
   $env:Path = "$env:JAVA_HOME\bin;" + $env:Path
   java -version
   ```

3. **Permanent (recommended):** Windows search → **Edit environment variables for your account** → New **`JAVA_HOME`** = that same folder → edit **`Path`** → add **`%JAVA_HOME%\bin`** → OK → **open a new** PowerShell.

**If the app cannot connect to Kafka**

- Confirm Part 1: `docker compose ps` shows Kafka **up**.
- If your broker is not on `localhost:9092`, set this **before** `spring-boot:run`:

  ```powershell
  $env:KAFKA_BOOTSTRAP_SERVERS="host:port"
  .\mvnw.cmd spring-boot:run
  ```

---

## Part 3 — Start the React dashboard (optional but recommended)

1. **New** PowerShell window.

2. Frontend folder:

   ```powershell
   cd "c:\Users\Shaunak Ghosh\Desktop\Vibecode\stream-anomaly-detector\frontend"
   ```

3. First time only — install dependencies:

   ```powershell
   npm install
   ```

4. Start the dev server:

   ```powershell
   npm run dev
   ```

5. Open the URL Vite prints (usually **http://localhost:5173**).

The UI calls **`/api/...`**, and Vite **proxies** those requests to **http://localhost:8080**, so you do not need to change the Spring port for local demo.

---

## Part 4 — What you should see (sanity check)

| Where | What |
|--------|------|
| **Backend console** | Scheduled messages, Kafka consumer activity, occasional `ANOMALY` log lines |
| **GET /api/events** | JSON array growing ~once per second |
| **GET /api/alerts** | Sometimes empty, sometimes rows when scoring flags anomalies |
| **Dashboard** | Metric cards updating; **Live events** table filling; **Anomaly alerts** when rules fire |

---

## Shut down (clean order)

1. Stop the UI: in the frontend terminal, **Ctrl+C**.
2. Stop Spring Boot: in the backend terminal, **Ctrl+C**.
3. Stop Kafka:

   ```powershell
   cd "c:\Users\Shaunak Ghosh\Desktop\Vibecode\stream-anomaly-detector"
   docker compose down
   ```

---

## No Docker? (advanced)

Install Apache Kafka locally, start a broker in **KRaft** mode, and point `KAFKA_BOOTSTRAP_SERVERS` at it. That path is longer and version-specific; for a hackathon, **Docker Compose above is the path of least pain**.
