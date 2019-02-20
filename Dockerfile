FROM gcr.io/distroless/java:11
ENV VERTICLE_NAME com.tracelink.tde.kernel.TLKernelVerticle
ENV VERTICLE_FILE vl-kernel-1.0.0-SNAPSHOT-fat.jar
ENV VERTICLE_HOME /usr/verticles
EXPOSE 8080
COPY target/$VERTICLE_FILE $VERTICLE_HOME/
#ADD cluster/cluster.xml /cluster/
WORKDIR $VERTICLE_HOME
ENTRYPOINT ["sh", "-c"]
CMD ["java -agentlib:jdwp=transport=dt_socket,server=y,address=8000,suspend=n -jar $VERTICLE_FILE -cluster -cp /cluster/"]