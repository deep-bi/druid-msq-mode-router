/*
 * Copyright Deep BI, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package bi.deep.msq.mode.router.security;

import com.google.inject.Inject;
import java.util.Collections;
import javax.servlet.http.HttpServletRequest;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.AuthorizationUtils;
import org.apache.druid.server.security.AuthorizerMapper;
import org.apache.druid.server.security.ForbiddenException;

public class Authorizer {
    private final AuthorizerMapper authorizerMapper;

    @Inject
    public Authorizer(AuthorizerMapper authorizerMapper) {
        this.authorizerMapper = authorizerMapper;
    }

    public void authorize(final HttpServletRequest req) {
        AuthorizationResult result =
                AuthorizationUtils.authorizeAllResourceActions(req, Collections.emptyList(), authorizerMapper);

        if (!result.allowAccessWithNoRestriction()) {
            throw new ForbiddenException(result.getErrorMessage());
        }
    }
}
