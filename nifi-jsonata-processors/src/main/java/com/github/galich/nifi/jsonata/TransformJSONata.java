package com.github.galich.nifi.jsonata;

import com.api.jsonata4java.expressions.EvaluateException;
import com.api.jsonata4java.expressions.Expressions;
import com.api.jsonata4java.expressions.ParseException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.TextNode;
import org.apache.nifi.annotation.behavior.DynamicProperty;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.SideEffectFree;
import org.apache.nifi.annotation.behavior.SupportsBatching;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Tags({"json", "jsonata", "transform", "convert"})
@CapabilityDescription("Transforms JSON content of a FlowFile using a JSONata expression. "
        + "Supports dynamic properties as JSONata variable bindings and NiFi Expression Language.")
@SideEffectFree
@SupportsBatching
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@DynamicProperty(
        name = "A JSONata variable name",
        value = "A value for the JSONata variable",
        expressionLanguageScope = ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
        description = "Each dynamic property is passed as a variable (binding) to the JSONata expression.")
public class TransformJSONata extends AbstractProcessor {

    static final AllowableValue OUTPUT_CONTENT = new AllowableValue(
            "flowfile-content", "FlowFile Content",
            "Write the transformation result to the FlowFile content, replacing the original JSON.");

    static final AllowableValue OUTPUT_ATTRIBUTE = new AllowableValue(
            "flowfile-attribute", "FlowFile Attribute",
            "Write the transformation result to a FlowFile attribute.");

    static final PropertyDescriptor JSONATA_EXPRESSION = new PropertyDescriptor.Builder()
            .name("JSONata Expression")
            .displayName("JSONata Expression")
            .description("The JSONata transformation expression to apply to the input JSON.")
            .required(true)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor OUTPUT_DESTINATION = new PropertyDescriptor.Builder()
            .name("Output Destination")
            .displayName("Output Destination")
            .description("Specifies where to write the transformation result.")
            .required(true)
            .allowableValues(OUTPUT_CONTENT, OUTPUT_ATTRIBUTE)
            .defaultValue(OUTPUT_CONTENT.getValue())
            .build();

    static final PropertyDescriptor OUTPUT_ATTRIBUTE_NAME = new PropertyDescriptor.Builder()
            .name("Output Attribute Name")
            .displayName("Output Attribute Name")
            .description("The name of the FlowFile attribute to write the result to. "
                    + "Required when Output Destination is 'flowfile-attribute'.")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("FlowFiles that are successfully transformed are routed to this relationship.")
            .build();

    static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("FlowFiles that fail transformation due to invalid JSON, "
                    + "invalid JSONata expression, or other errors are routed to this relationship.")
            .build();

    static final String ERROR_ATTRIBUTE = "jsonata.error";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            JSONATA_EXPRESSION,
            OUTPUT_DESTINATION,
            OUTPUT_ATTRIBUTE_NAME
    );

    private static final Set<Relationship> RELATIONSHIPS = Set.of(REL_SUCCESS, REL_FAILURE);

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    protected PropertyDescriptor getSupportedDynamicPropertyDescriptor(final String propertyDescriptorName) {
        return new PropertyDescriptor.Builder()
                .name(propertyDescriptorName)
                .required(false)
                .dynamic(true)
                .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
                .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
                .build();
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        getLogger().debug("Processing FlowFile: {}", flowFile);

        // Read FlowFile content as string
        final String jsonContent;
        try {
            jsonContent = readFlowFileContent(session, flowFile);
        } catch (IOException e) {
            getLogger().error("Failed to read FlowFile content", e);
            flowFile = session.putAttribute(flowFile, ERROR_ATTRIBUTE, "Failed to read FlowFile content: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        // Parse input JSON
        final JsonNode inputJson;
        try {
            inputJson = OBJECT_MAPPER.readTree(jsonContent);
        } catch (IOException e) {
            getLogger().error("Invalid JSON in FlowFile content", e);
            flowFile = session.putAttribute(flowFile, ERROR_ATTRIBUTE, "Invalid JSON: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        // Evaluate Expression Language in JSONata expression
        final String expressionStr = context.getProperty(JSONATA_EXPRESSION)
                .evaluateAttributeExpressions(flowFile)
                .getValue();

        // Parse and evaluate JSONata expression
        final JsonNode result;
        try {
            final Expressions expression = Expressions.parse(expressionStr);

            // Bind dynamic properties as variables
            for (final Map.Entry<PropertyDescriptor, String> entry : context.getProperties().entrySet()) {
                if (entry.getKey().isDynamic()) {
                    final String bindingName = entry.getKey().getName();
                    final String bindingValue = context.getProperty(entry.getKey())
                            .evaluateAttributeExpressions(flowFile)
                            .getValue();
                    expression.getEnvironment().setVariable("$" + bindingName, new TextNode(bindingValue));
                }
            }

            result = expression.evaluate(inputJson);
        } catch (ParseException e) {
            getLogger().error("Invalid JSONata expression: {}", expressionStr, e);
            flowFile = session.putAttribute(flowFile, ERROR_ATTRIBUTE, "Invalid JSONata expression: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        } catch (EvaluateException e) {
            getLogger().error("JSONata evaluation error", e);
            flowFile = session.putAttribute(flowFile, ERROR_ATTRIBUTE, "JSONata evaluation error: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        } catch (IOException e) {
            getLogger().error("Error during JSONata evaluation", e);
            flowFile = session.putAttribute(flowFile, ERROR_ATTRIBUTE, "Error during evaluation: " + e.getMessage());
            session.transfer(flowFile, REL_FAILURE);
            return;
        }

        final String resultStr = (result == null) ? "null" : result.toString();

        // Write result based on output destination
        final String outputDestination = context.getProperty(OUTPUT_DESTINATION).getValue();

        if (OUTPUT_ATTRIBUTE.getValue().equals(outputDestination)) {
            final String attributeName = context.getProperty(OUTPUT_ATTRIBUTE_NAME)
                    .evaluateAttributeExpressions(flowFile)
                    .getValue();

            if (attributeName == null || attributeName.isEmpty()) {
                getLogger().error("Output Attribute Name is required when Output Destination is 'flowfile-attribute'");
                flowFile = session.putAttribute(flowFile, ERROR_ATTRIBUTE,
                        "Output Attribute Name is required when Output Destination is 'flowfile-attribute'");
                session.transfer(flowFile, REL_FAILURE);
                return;
            }

            flowFile = session.putAttribute(flowFile, attributeName, resultStr);
        } else {
            flowFile = session.write(flowFile, outputStream ->
                    outputStream.write(resultStr.getBytes(StandardCharsets.UTF_8)));
        }

        getLogger().debug("JSONata transformation completed successfully");
        session.transfer(flowFile, REL_SUCCESS);
    }

    private String readFlowFileContent(final ProcessSession session, final FlowFile flowFile) throws IOException {
        try (final InputStream inputStream = session.read(flowFile);
             final ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
            final byte[] buffer = new byte[8192];
            int len;
            while ((len = inputStream.read(buffer)) != -1) {
                baos.write(buffer, 0, len);
            }
            return baos.toString(StandardCharsets.UTF_8);
        }
    }
}
