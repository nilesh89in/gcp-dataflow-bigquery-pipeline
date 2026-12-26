FROM gcr.io/dataflow-templates-base/java21-template-launcher-base:20261217-rc00
COPY target/ret-trans-processor-0.1.0-SNAPSHOT.jar /template/processor.jar
ENV FLEX_TEMPLATE_JAVA_MAIN_CLASS=com.ret.trans.TransactionPipeline
ENV FLEX_TEMPLATE_JAVA_CLASSPATH=/template/processor.jar
