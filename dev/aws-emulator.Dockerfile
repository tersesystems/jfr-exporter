# AWS Emulator image for local development, following the official guide:
# https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-docker.html
# AWS publishes no prebuilt image; this builds one from the Linux RPM.
# RPM_ARCH is x86_64 or aarch64 (dev/run-aws-emulator.sh selects it).
ARG RPM_ARCH=x86_64
FROM public.ecr.aws/amazonlinux/amazonlinux:2023-minimal
ARG RPM_ARCH
ADD https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/latest/aws-emulator-${RPM_ARCH}.rpm /tmp/aws-emulator.rpm
RUN rpm -i /tmp/aws-emulator.rpm && rm /tmp/aws-emulator.rpm \
    && mkdir -p /home/emulator && chown 1000 /home/emulator
USER 1000
ENV HOME=/home/emulator EMULATOR_BIND_ADDRESS=0.0.0.0
ENTRYPOINT ["aws-emulator"]
