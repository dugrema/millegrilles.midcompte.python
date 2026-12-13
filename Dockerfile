FROM nexus.maple.maceroc.com/docker_millegrilles/millegrilles/messages_python:2026.9.54 AS stage1

ARG PIP_INDEX_URL=https://pypi.org/simple/
ARG PIP_TRUSTED_HOST=pypi.org

ENV BUILD_FOLDER=/opt/millegrilles/build \
    BUNDLE_FOLDER=/opt/millegrilles/dist \
    PYTHONPATH=/opt/millegrilles/dist \
    SRC_FOLDER=/opt/millegrilles/build/src \
    PIP_INDEX_URL="$PIP_INDEX_URL" \
    PIP_TRUSTED_HOST="$PIP_TRUSTED_HOST" \
    KEY_PEM=/run/secrets/key_cert.pem \
    XKEY_PEM=/run/secrets/xkey.pem \
    CA_PEM=/run/secrets/pki.millegrille.cert \
    MQ_URL=https://mq:8443/rabbitmq \
    MQ_HOSTNAME=mq \
    MQ_PORT=5673 \
    MG_REDIS_HOST=redis \
    MG_REDIS_PORT=6379 \
    WEB_PORT=1443

WORKDIR /opt/millegrilles/build

COPY requirements.txt $BUILD_FOLDER/requirements.txt

RUN pip3 install --no-cache-dir -r $BUILD_FOLDER/requirements.txt && \
    mkdir -p /var/opt/millegrilles/staging

FROM stage1

COPY . $BUILD_FOLDER

RUN python3 ./setup.py install && \
    chown -R 1000:1000 /var/opt/millegrilles

VOLUME ["/var/opt/millegrilles/staging"]

WORKDIR /opt/millegrilles/dist

USER 1000:1000

CMD ["-m", "millegrilles_midcompte"]
