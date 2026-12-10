FROM python:3.11.14-slim-bookworm

# DBT_PROJECT_DIR / DBT_PROFILES_DIR: dbt finds the project and profiles.yml wherever the container
# starts. Kestra runs the task in its own working directory, not in /dbt.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DBT_PROJECT_DIR=/dbt \
    DBT_PROFILES_DIR=/dbt

# The pinned dbt-core and dbt-bigquery. No dbt packages, so no `dbt deps` and no git in the image.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# The project is copied in, not mounted: a container that Kestra starts sees no repository.
# Every change under transformation/dbt/ therefore needs `docker compose build dbt`.
WORKDIR /dbt
COPY . /dbt

# Idle like the ingestion image, so that `docker compose run dbt dbt build` and the build by
# `docker compose up --build` work. The dbt build itself is a one-shot command.
CMD ["sleep", "infinity"]
