ARG BUILD_FROM
FROM $BUILD_FROM
RUN apk add --no-cache python3 py3-numpy py3-pillow tzdata
COPY app /app
ENV S6_KEEP_ENV=1
CMD ["python3", "-u", "/app/server.py"]
