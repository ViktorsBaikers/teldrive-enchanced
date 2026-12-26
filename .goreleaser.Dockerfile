FROM --platform=$BUILDPLATFORM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2 AS cache
RUN mkdir -p /cache/images

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=cache --chown=65532:65532 /cache/ /var/cache/teldrive/
ENV TELDRIVE_CACHE_IMAGES_DIRECTORY=/var/cache/teldrive/images
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/teldrive /usr/bin/teldrive
EXPOSE 8080
ENTRYPOINT ["/usr/bin/teldrive"]
CMD ["serve"]
