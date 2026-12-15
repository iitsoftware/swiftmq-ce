/*
 * Copyright 2026 IIT Software GmbH
 *
 * IIT Software GmbH licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package com.swiftmq.impl.store.standard.processor.check.po;

import com.swiftmq.tools.pipeline.POObject;
import com.swiftmq.tools.pipeline.POVisitor;

/**
 * Verifies the copy of page.db taken during the checkpoint. Carries the copy failure, if any, so that the result is
 * always published and the copy removed by the same code path.
 */
public class RunCheck extends POObject {
    private final Exception copyException;

    public RunCheck(Exception copyException) {
        super(null, null);
        this.copyException = copyException;
    }

    public Exception getCopyException() {
        return copyException;
    }

    public void accept(POVisitor poVisitor) {
        ((EventVisitor) poVisitor).visit(this);
    }

    public String toString() {
        return "[RunCheck, copyException=" + copyException + "]";
    }
}
