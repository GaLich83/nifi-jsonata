# TransformJSONata

## Bundle

```
com.github.galich.nifi | nifi-jsonata-nar
```

## Description

Transforms JSON content of a FlowFile using a [JSONata](https://jsonata.org/) expression.
The processor reads the incoming FlowFile content as JSON, applies a configurable JSONata transformation expression, and writes the result either back to the FlowFile content or to a FlowFile attribute.

Supports NiFi Expression Language in the transformation expression and dynamic properties, allowing values to be derived from FlowFile attributes and system properties at runtime.

**Tags:** json, jsonata, transform, convert

**Input Requirement:** INPUT_REQUIRED

**Sensitive Dynamic Properties:** No

## Properties

### JSONata Expression

The JSONata transformation expression to apply to the input JSON.

| | |
|---|---|
| **API Name** | `JSONata Expression` |
| **Default Value** | |
| **Allowable Values** | |
| **Expression Language Scope** | FlowFile Attributes |
| **Required** | true |

### Output Destination

Specifies where to write the transformation result.

| | |
|---|---|
| **API Name** | `Output Destination` |
| **Default Value** | `flowfile-content` |
| **Allowable Values** | `flowfile-content` — Write the transformation result to the FlowFile content, replacing the original JSON. `flowfile-attribute` — Write the transformation result to a FlowFile attribute. |
| **Expression Language Scope** | Not Supported |
| **Required** | true |

### Output Attribute Name

The name of the FlowFile attribute to write the result to. Required when Output Destination is `flowfile-attribute`.

| | |
|---|---|
| **API Name** | `Output Attribute Name` |
| **Default Value** | |
| **Allowable Values** | |
| **Expression Language Scope** | FlowFile Attributes |
| **Required** | false |

## Dynamic Properties

Each dynamic property is passed as a variable (binding) to the JSONata expression.

| | |
|---|---|
| **Expression Language Scope** | FlowFile Attributes |
| **Sensitive** | false |

A dynamic property with the name `myVar` becomes available inside the JSONata expression as `$myVar`.

### Example: Using Dynamic Properties as Bindings

**Input FlowFile content:**

```json
{
  "firstName": "John",
  "lastName": "Doe",
  "role": "developer"
}
```

**Processor configuration:**

| Property | Value |
|---|---|
| JSONata Expression | `$greeting & ", " & $.firstName & " " & $.lastName & "! Dept: " & $dept` |
| Output Destination | `flowfile-content` |
| **greeting** *(dynamic)* | `Hello` |
| **dept** *(dynamic)* | `Engineering` |

**Output FlowFile content:**

```json
"Hello, John Doe! Dept: Engineering"
```

Dynamic properties also support NiFi Expression Language, so values can reference FlowFile attributes:

| Property | Value |
|---|---|
| **environment** *(dynamic)* | `${env:NIFI_ENV}` |
| **correlationId** *(dynamic)* | `${uuid()}` |

The JSONata expression can then use `$environment` and `$correlationId` as variables.

## Relationships

| Name | Description |
|---|---|
| **success** | FlowFiles that are successfully transformed are routed to this relationship. |
| **failure** | FlowFiles that fail transformation due to invalid JSON, invalid JSONata expression, or other errors are routed to this relationship. |

## Writes Attributes

| Attribute | Description |
|---|---|
| **jsonata.error** | The error message when the FlowFile is routed to the `failure` relationship. Set on invalid JSON input, invalid JSONata expression, or evaluation errors. |

## Build

Requires Java 21 and Maven 3.9+. Maven Wrapper is included.

```bash
./mvnw clean package
```

The NAR file will be generated at `nifi-jsonata-nar/target/nifi-jsonata-nar-<version>.nar`.

## Deployment

Copy the NAR file to the `lib/` directory of your Apache NiFi installation and restart NiFi.

```bash
cp nifi-jsonata-nar/target/nifi-jsonata-nar-*.nar $NIFI_HOME/lib/
```

