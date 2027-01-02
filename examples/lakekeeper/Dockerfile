FROM curlimages/curl:8.11.1 AS certs
FROM ubuntu:26.04
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
