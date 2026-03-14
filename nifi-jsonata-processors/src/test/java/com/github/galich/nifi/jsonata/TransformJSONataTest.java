package com.github.galich.nifi.jsonata;

import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class TransformJSONataTest {

    private TestRunner runner;

    @BeforeEach
    void setUp() {
        runner = TestRunners.newTestRunner(TransformJSONata.class);
    }

    @Test
    void testBasicTransformToContent() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$.name");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-content");

        runner.enqueue("{\"name\": \"Alice\", \"age\": 30}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_SUCCESS, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_SUCCESS).get(0);
        result.assertContentEquals("\"Alice\"");
    }

    @Test
    void testTransformToAttribute() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$.name");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-attribute");
        runner.setProperty(TransformJSONata.OUTPUT_ATTRIBUTE_NAME, "result");

        runner.enqueue("{\"name\": \"Bob\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_SUCCESS, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_SUCCESS).get(0);
        assertEquals("\"Bob\"", result.getAttribute("result"));
        // Original content should be preserved
        result.assertContentEquals("{\"name\": \"Bob\"}");
    }

    @Test
    void testDynamicPropertiesAsBindings() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$prefix & \" \" & $.name");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-content");
        runner.setProperty("prefix", "Hello");

        runner.enqueue("{\"name\": \"World\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_SUCCESS, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_SUCCESS).get(0);
        result.assertContentEquals("\"Hello World\"");
    }

    @Test
    void testInvalidJsonRoutesToFailure() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$.name");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-content");

        runner.enqueue("not valid json");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_FAILURE, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_FAILURE).get(0);
        assertNotNull(result.getAttribute(TransformJSONata.ERROR_ATTRIBUTE));
    }

    @Test
    void testInvalidExpressionRoutesToFailure() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$$$[[[invalid");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-content");

        runner.enqueue("{\"name\": \"test\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_FAILURE, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_FAILURE).get(0);
        assertNotNull(result.getAttribute(TransformJSONata.ERROR_ATTRIBUTE));
    }

    @Test
    void testUnicodeSupport() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$.greeting");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-content");

        runner.enqueue("{\"greeting\": \"Привет, мир! 你好世界 🌍\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_SUCCESS, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_SUCCESS).get(0);
        result.assertContentEquals("\"Привет, мир! 你好世界 🌍\"");
    }

    @Test
    void testMissingAttributeNameRoutesToFailure() {
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, "$.name");
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-attribute");
        // Output Attribute Name is not set

        runner.enqueue("{\"name\": \"test\"}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_FAILURE, 1);
        MockFlowFile result = runner.getFlowFilesForRelationship(TransformJSONata.REL_FAILURE).get(0);
        assertNotNull(result.getAttribute(TransformJSONata.ERROR_ATTRIBUTE));
    }

    @Test
    void testComplexTransformation() {
        String expression = "{ \"fullName\": $.firstName & \" \" & $.lastName, \"adult\": $.age >= 18 }";
        runner.setProperty(TransformJSONata.JSONATA_EXPRESSION, expression);
        runner.setProperty(TransformJSONata.OUTPUT_DESTINATION, "flowfile-content");

        runner.enqueue("{\"firstName\": \"John\", \"lastName\": \"Doe\", \"age\": 25}");
        runner.run();

        runner.assertAllFlowFilesTransferred(TransformJSONata.REL_SUCCESS, 1);
    }
}
