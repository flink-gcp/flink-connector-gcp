/*
 * Copyright 2026 The flink-gcp authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.github.flink.gcp.connector.cloudtasks.sink;

import org.apache.flink.annotation.Public;

import com.google.cloud.tasks.v2.QueueName;
import io.github.flink.gcp.connector.base.options.ResourceNames;

import java.io.Serializable;
import java.util.Objects;

/**
 * A fully-qualified Cloud Tasks queue reference: project, location and queue.
 *
 * <p>The location is part of the identity because queues are regional and one project may hold
 * queues in several regions.
 *
 * <p>Instances are pure queue <em>identity</em>: {@link #equals(Object)} and {@link #hashCode()}
 * are defined over exactly (project, location, queue). Queue configuration — the rate limits and
 * the default retry policy that pace dispatch — is not expressible here: it belongs to the queue
 * itself and is applied by whoever creates it, not by this sink. A task can carry its own retry
 * configuration, which its serializer sets.
 *
 * <p>Instances are immutable; the resource path and hash are precomputed, so they are cheap to use
 * on the per-record write path. Resolvers should still cache and reuse instances instead of
 * re-creating them per record.
 */
@Public
public final class QueueDestination implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String project;
    private final String location;
    private final String queue;
    private final String queuePath;
    private final int hash;

    private QueueDestination(String project, String location, String queue) {
        this.project = project;
        this.location = location;
        this.queue = queue;
        this.queuePath = QueueName.format(project, location, queue);
        this.hash = Objects.hash(project, location, queue);
    }

    /**
     * Creates a {@link QueueDestination} from bare ids, not resource paths.
     *
     * @param project the Google Cloud project id
     * @param location the queue's location (for example {@code asia-northeast1})
     * @param queue the queue id
     * @return the destination
     * @throws IllegalArgumentException if a component is null or blank, has leading or trailing
     *     whitespace, contains {@code '/'}, or is exactly {@code .} or {@code ..} — a separator
     *     would make the composed resource path address a different resource, and a dot segment is
     *     path navigation rather than a name
     */
    public static QueueDestination of(String project, String location, String queue) {
        ResourceNames.checkComponent(project, "project");
        ResourceNames.checkComponent(location, "location");
        ResourceNames.checkComponent(queue, "queue");
        return new QueueDestination(project, location, queue);
    }

    /** Returns the Google Cloud project id, given as a bare id rather than a resource path. */
    public String getProject() {
        return project;
    }

    /**
     * Returns the queue's location — the Google Cloud region, such as {@code asia-northeast1}, that
     * holds the queue.
     */
    public String getLocation() {
        return location;
    }

    /** Returns the queue id, given as a bare id rather than a resource path. */
    public String getQueue() {
        return queue;
    }

    /**
     * Returns the queue path in the {@code projects/PROJECT/locations/LOCATION/queues/QUEUE} form
     * used by the Cloud Tasks API.
     */
    public String toQueuePath() {
        return queuePath;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        QueueDestination that = (QueueDestination) o;
        return project.equals(that.project)
                && location.equals(that.location)
                && queue.equals(that.queue);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public String toString() {
        return project + "/" + location + "/" + queue;
    }
}
