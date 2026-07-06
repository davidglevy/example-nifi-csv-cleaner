/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dgl.nifi;

import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.util.StopWatch;

import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Tags({"csv", "text", "transform"})
@CapabilityDescription("Normalizes delimited text that uses multi-character field and line separators "
        + "into standard double-quoted CSV, routing to success or failure.")
public class CsvCleanerProcessor extends AbstractProcessor {

    public static final PropertyDescriptor FIELD_SEPERATOR_PROP = new PropertyDescriptor
            .Builder().name("FIELD_SEPERATOR")
            .displayName("Field Seperator")
            .description("A potentially multi character field seperator")
            .defaultValue("~^~")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor LINE_SEPERATOR_PROP = new PropertyDescriptor
            .Builder().name("LINE_SEPERATOR")
            .displayName("Line Seperator")
            .description("A potentially multi character line seperator")
            .defaultValue("-|")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final Relationship SUCCESS_RELATIONSHIP = new Relationship.Builder()
            .name("success")
            .description("Successful processing")
            .build();

    public static final Relationship FAILURE_RELATIONSHIP = new Relationship.Builder()
            .name("failure")
            .description("Failed processing")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            FIELD_SEPERATOR_PROP,
            LINE_SEPERATOR_PROP);

    private static final Set<Relationship> RELATIONSHIPS = Set.of(
            SUCCESS_RELATIONSHIP,
            FAILURE_RELATIONSHIP);

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    public List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if ( flowFile == null ) {
            return;
        }

        final ComponentLog logger = getLogger();

        final StopWatch stopWatch = new StopWatch(true);

        String fieldSeperator = context.getProperty(FIELD_SEPERATOR_PROP).getValue();
        String lineSeperator = context.getProperty(LINE_SEPERATOR_PROP).getValue();

        try {

        	final ReplacerStreamCallback replacer = new ReplacerStreamCallback();
        	replacer.setFieldSeperator(fieldSeperator);
        	replacer.setLineSeperator(lineSeperator);

        	flowFile = session.write(flowFile, replacer);

        } catch (Exception e) {
            logger.warn("Transferred " + flowFile + " to 'failure' due to " + e, e);
            session.transfer(flowFile, FAILURE_RELATIONSHIP);
            return;
        }
        logger.info("Transferred {} to 'success'", new Object[] {flowFile});
        session.getProvenanceReporter().modifyContent(flowFile, stopWatch.getElapsed(TimeUnit.MILLISECONDS));
        session.transfer(flowFile, SUCCESS_RELATIONSHIP);
    }
}
