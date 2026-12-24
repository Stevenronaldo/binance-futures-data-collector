FROM public.ecr.aws/lambda/python:3.12

ENV PYTHONUNBUFFERED=1
ENV DBT_TARGET_PATH=/tmp/target
ENV DBT_LOG_PATH=/tmp/logs
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false
ENV DBT_PROFILES_DIR=/var/task

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN dbt deps

CMD ["dbt_handler.handler"]