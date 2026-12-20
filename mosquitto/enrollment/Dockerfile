FROM eclipse-mosquitto@sha256:75d6662dee52c947dc9dd9c29f1d8d7ffef78ddaf38001caa09755681e8bbc98 AS build
USER root
RUN apk --no-cache add build-base cjson-dev && wget -q https://mosquitto.org/files/source/mosquitto-2.1.2.tar.gz -O /tmp/mosq.tar.gz \
    && echo 'fd905380691ac65ea5a93779e8214941829e3d6e038d5edff9eac5fd74cbed02  /tmp/mosq.tar.gz' | sha256sum -c - \
    && tar -C /tmp -xzf /tmp/mosq.tar.gz
COPY session_scope.c /tmp/session_scope.c
RUN cc -std=gnu11 -Wall -Wextra -Werror -I/tmp/mosquitto-2.1.2/include -shared -fPIC /tmp/session_scope.c -o /tmp/ukmesh_session_scope.so

FROM eclipse-mosquitto@sha256:75d6662dee52c947dc9dd9c29f1d8d7ffef78ddaf38001caa09755681e8bbc98
COPY --from=build --chown=1883:1883 /tmp/ukmesh_session_scope.so /usr/lib/ukmesh_session_scope.so
USER 1883:1883
