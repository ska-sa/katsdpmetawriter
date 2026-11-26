ARG KATSDPDOCKERBASE_REGISTRY=harbor.sdp.kat.ac.za/dpp

FROM $KATSDPDOCKERBASE_REGISTRY/docker-base-build AS build



# Install dependencies
COPY --chown=kat:kat requirements.txt /tmp/install/requirements.txt

RUN  uv pip install --no-deps -r /tmp/install/requirements.txt && \
    uv pip check

# Install the current package
COPY --chown=kat:kat . /tmp/install/katsdpmetawriter
WORKDIR /tmp/install/katsdpmetawriter

# Required to build pycairo - provides cairo header files and cairo.pc for pkg-config
USER root
RUN apt-get update && apt-get install -y \
    libcairo2-dev \
    && apt-get clean
USER kat

RUN uv pip install --no-deps . && \
    pip check

#######################################################################

FROM $KATSDPDOCKERBASE_REGISTRY/docker-base-runtime
LABEL maintainer="sdpdev+katsdpmetawriter@ska.ac.za"

COPY --from=build --chown=kat:kat /home/kat/ve3 /home/kat/ve3
ENV PATH="$PATH_PYTHON3" VIRTUAL_ENV="$VIRTUAL_ENV_PYTHON3"

EXPOSE 2049
