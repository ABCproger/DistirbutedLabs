FROM apache/kafka:3.9.1

USER root
RUN apk add --no-cache iproute2 iproute2-tc python3 py3-pip \
 && pip3 install --no-cache-dir --break-system-packages kafka-python==2.2.15

ENV PATH="/opt/kafka/bin:${PATH}"
WORKDIR /lab
