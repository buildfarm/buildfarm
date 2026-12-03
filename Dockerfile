# A minimal container for building and running buildfarm services.
# We copy in the current state of the reposiory to test against PR changes.
#FROM ubuntu:18.04@sha256:152dc042452c496007f07ca9127571cb9c29697f42acbfad72324b2bb2e43c98
FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391

# For network stability we allow apt-get to retry.
# The "80" is required for config priority but its not specifically important.
RUN echo 'APT::Acquire::Retries "5";' > /etc/apt/apt.conf.d/80retries

RUN apt update
RUN apt -y install wget git zip python3-pip python3-dateutil gcc default-jdk-headless g++ redis redis-server
COPY . buildfarm
