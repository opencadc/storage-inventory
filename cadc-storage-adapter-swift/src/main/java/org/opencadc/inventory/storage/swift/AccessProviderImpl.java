/*
************************************************************************
*******************  CANADIAN ASTRONOMY DATA CENTRE  *******************
**************  CENTRE CANADIEN DE DONNÉES ASTRONOMIQUES  **************
*
*  (c) 2026.                            (c) 2026.
*  Government of Canada                 Gouvernement du Canada
*  National Research Council            Conseil national de recherches
*  Ottawa, Canada, K1A 0R6              Ottawa, Canada, K1A 0R6
*  All rights reserved                  Tous droits réservés
*
*  NRC disclaims any warranties,        Le CNRC dénie toute garantie
*  expressed, implied, or               énoncée, implicite ou légale,
*  statutory, of any kind with          de quelque nature que ce
*  respect to the software,             soit, concernant le logiciel,
*  including without limitation         y compris sans restriction
*  any warranty of merchantability      toute garantie de valeur
*  or fitness for a particular          marchande ou de pertinence
*  purpose. NRC shall not be            pour un usage particulier.
*  liable in any event for any          Le CNRC ne pourra en aucun cas
*  damages, whether direct or           être tenu responsable de tout
*  indirect, special or general,        dommage, direct ou indirect,
*  consequential or incidental,         particulier ou général,
*  arising from the use of the          accessoire ou fortuit, résultant
*  software.  Neither the name          de l'utilisation du logiciel. Ni
*  of the National Research             le nom du Conseil National de
*  Council of Canada nor the            Recherches du Canada ni les noms
*  names of its contributors may        de ses  participants ne peuvent
*  be used to endorse or promote        être utilisés pour approuver ou
*  products derived from this           promouvoir les produits dérivés
*  software without specific prior      de ce logiciel sans autorisation
*  written permission.                  préalable et particulière
*                                       par écrit.
*
*  This file is part of the             Ce fichier fait partie du projet
*  OpenCADC project.                    OpenCADC.
*
*  OpenCADC is free software:           OpenCADC est un logiciel libre ;
*  you can redistribute it and/or       vous pouvez le redistribuer ou le
*  modify it under the terms of         modifier suivant les termes de
*  the GNU Affero General Public        la “GNU Affero General Public
*  License as published by the          License” telle que publiée
*  Free Software Foundation,            par la Free Software Foundation
*  either version 3 of the              : soit la version 3 de cette
*  License, or (at your option)         licence, soit (à votre gré)
*  any later version.                   toute version ultérieure.
*
*  OpenCADC is distributed in the       OpenCADC est distribué
*  hope that it will be useful,         dans l’espoir qu’il vous
*  but WITHOUT ANY WARRANTY;            sera utile, mais SANS AUCUNE
*  without even the implied             GARANTIE : sans même la garantie
*  warranty of MERCHANTABILITY          implicite de COMMERCIALISABILITÉ
*  or FITNESS FOR A PARTICULAR          ni d’ADÉQUATION À UN OBJECTIF
*  PURPOSE.  See the GNU Affero         PARTICULIER. Consultez la Licence
*  General Public License for           Générale Publique GNU Affero
*  more details.                        pour plus de détails.
*
*  You should have received             Vous devriez avoir reçu une
*  a copy of the GNU Affero             copie de la Licence Générale
*  General Public License along         Publique GNU Affero avec
*  with OpenCADC.  If not, see          OpenCADC ; si ce n’est
*  <http://www.gnu.org/licenses/>.      pas le cas, consultez :
*                                       <http://www.gnu.org/licenses/>.
*
************************************************************************
*/

package org.opencadc.inventory.storage.swift;

import ca.nrc.cadc.net.FileContent;
import ca.nrc.cadc.net.HttpGet;
import ca.nrc.cadc.net.HttpPost;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import org.apache.log4j.Logger;
import org.javaswift.joss.client.factory.AuthenticationMethod;
import org.javaswift.joss.client.factory.TempUrlHashPrefixSource;
import org.javaswift.joss.model.Access;
import org.json.JSONArray;
import org.json.JSONObject;
import org.json.JSONTokener;

/**
 * Implementation of a javaswift AccessProvider for AuthenticationMethod.EXTERNAL mode.
 * Supports two authentication flows:
 * <ul>
 *   <li>{@link Mode#SWIFT_V1}: Swift Auth v1 (X-Auth-User / X-Auth-Key headers); storage URL
 *       is taken from the X-Storage-Url response header</li>
 *   <li>{@link Mode#KEYSTONE_APP_CREDENTIAL}: Keystone v3 application credential
 *       (OS_APPLICATION_CREDENTIAL_ID / OS_APPLICATION_CREDENTIAL_SECRET); storage URL
 *       is the public object-store endpoint from the token service catalog </li>
 * </ul>
 *
 * @author pdowler
 */
public class AccessProviderImpl implements AuthenticationMethod.AccessProvider {
    private static final Logger log = Logger.getLogger(AccessProviderImpl.class);

    private static final String JSON_CONTENT_TYPE = "application/json";
    private static final String SUBJECT_TOKEN_HEADER = "X-Subject-Token";

    private static final String APP_CREDENTIAL_METHOD = "application_credential";
    private static final String TOKENS_PATH = "/auth/tokens";

    public enum Mode {
        SWIFT_V1,
        KEYSTONE_APP_CREDENTIAL
    }

    private final Mode mode;
    private final URL authURL;
    private final String user; // swift v1: username
    private final String key; // swift v1: key
    private final String credID; // keystone: application credential id
    private final String credSecret; // keystone: application credential secret
    private final String authRequestBody; // keystone only, built once

    private AccessProviderImpl(Mode mode, URL authURL, String user, String key, String credID, String credSecret) {
        if (mode == null || authURL == null) {
            throw new IllegalArgumentException("mode, authURL, user, and key are required");
        }
        this.mode = mode;
        this.user = user;
        this.key = key;
        this.credID = credID;
        this.credSecret = credSecret;

        if (mode == Mode.KEYSTONE_APP_CREDENTIAL) {
            if (credID == null || credSecret == null) {
                throw new IllegalArgumentException("credID and credSecret are required for mode: " + mode);
            }
            this.authURL = toTokensURL(authURL.toExternalForm()); // fail fast on bad config
            this.authRequestBody = buildAppCredentialRequest(this.credID, this.credSecret).toString();
        } else {
            if (user == null || key == null) {
                throw new IllegalArgumentException("user and key are required for mode: " + mode);
            }
            this.authURL = authURL;
            this.authRequestBody = null;
        }
    }

    public static AccessProviderImpl swiftV1(URL authURL, String user, String key) {
        return new AccessProviderImpl(Mode.SWIFT_V1, authURL, user, key, null, null);
    }

    public static AccessProviderImpl appCredential(URL authURL, String credID, String credSecret) {
        return new AccessProviderImpl(Mode.KEYSTONE_APP_CREDENTIAL, authURL, null, null, credID, credSecret);
    }

    @Override
    public Access authenticate() {
        log.debug("AccessProvider.authenticate mode=" + mode + " - START");
        Access ret;
        switch (mode) {
            case SWIFT_V1:
                ret = authenticateSwiftV1();
                break;
            case KEYSTONE_APP_CREDENTIAL:
                ret = authenticateAppCredential();
                break;
            default:
                throw new IllegalStateException("unsupported mode: " + mode);
        }
        log.debug("AccessProvider.authenticate mode=" + mode + " - DONE");
        return ret;
    }

    public Access authenticateSwiftV1() {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        HttpGet login = new HttpGet(authURL, bos);
        login.setFollowRedirects(true);
        login.setRequestProperty("X-Auth-User", user);
        login.setRequestProperty("X-Auth-Key", key);
        login.run();
        log.debug("auth: " + login.getResponseCode() + " " + login.getContentType());
        if (login.getThrowable() != null) {
            throw new RuntimeException("auth failure", login.getThrowable());
        }
        String storageURL = login.getResponseHeader("X-Storage-Url");
        //String storageToken = login.getResponseHeader("X-Storage-Token");
        String authToken = login.getResponseHeader("X-Auth-Token");
        log.debug("storageURL: " + storageURL);
        //log.debug("storageToken: " + storageToken);
        log.debug("authToken: " + authToken);
        log.debug("body: " + bos.toString());

        TokenAccess ret = new TokenAccess();
        ret.storageURL = storageURL.replace("http://", "https://").replace(":8080", "");
        ret.token = authToken;
        return ret;
    }

    private Access authenticateAppCredential() {
        FileContent content = new FileContent(authRequestBody, JSON_CONTENT_TYPE, StandardCharsets.UTF_8);
        HttpPost post = new HttpPost(authURL, content, true);

        final String token;
        final JSONObject tokenResponse;
        try {
            // throws NotAuthenticatedException (401), AccessControlException (403), etc.
            post.prepare();
            int code = post.getResponseCode();
            if (code != 201) {
                throw new IllegalStateException("keystone auth failed: HTTP " + code);
            }
            token = post.getResponseHeader(SUBJECT_TOKEN_HEADER);
            if (token == null) {
                throw new IllegalStateException("keystone auth: no X-Subject-Token header");
            }
            try (InputStream in = post.getInputStream()) {
                if (in == null) {
                    throw new IllegalStateException("keystone auth: no response body");
                }
                tokenResponse = new JSONObject(new JSONTokener(in)); // stream parse, no intermediate String
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("keystone auth interrupted", ex);
        } catch (Exception ex) {
            throw new IllegalStateException("keystone auth failed: " + ex.getMessage(), ex);
        }

        log.debug("keystone application credential auth OK");
        TokenAccess ret = new TokenAccess();
        ret.storageURL = extractObjectStorePublicUrl(tokenResponse);
        ret.token = token;
        return ret;
    }

    static URL toTokensURL(String authURL) {
        String base = authURL.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        if (!base.endsWith("/v3")) {
            base = base + "/v3";
        }
        try {
            return URI.create(base + TOKENS_PATH).toURL();
        } catch (IOException | IllegalArgumentException ex) {
            throw new IllegalStateException("invalid auth URL: " + authURL, ex);
        }
    }

    /**
     * Build Keystone v3 application credential auth request:
     * {"auth":{"identity":{"methods":["application_credential"],
     * "application_credential":{"id":"...","secret":"..."}}}}
     */
    static JSONObject buildAppCredentialRequest(String credID, String credSecret) {
        JSONObject appCred = new JSONObject()
                .put("id", credID)
                .put("secret", credSecret);

        JSONObject identity = new JSONObject()
                .put("methods", new JSONArray().put(APP_CREDENTIAL_METHOD))
                .put(APP_CREDENTIAL_METHOD, appCred);
        return new JSONObject()
                .put("auth", new JSONObject().put("identity", identity));
    }

    private static String extractObjectStorePublicUrl(JSONObject tokenResponse) {
        JSONObject tokenObj = tokenResponse.optJSONObject("token");
        if (tokenObj == null) {
            throw new IllegalStateException("Missing 'token' object in response");
        }

        JSONArray catalog = tokenObj.optJSONArray("catalog");
        if (catalog == null) {
            throw new IllegalStateException("Missing 'catalog' array in token response");
        }

        for (int i = 0; i < catalog.length(); i++) {
            JSONObject service = catalog.optJSONObject(i);
            if (service == null || !"object-store".equals(service.optString("type"))) {
                continue;
            }

            JSONArray endpoints = service.optJSONArray("endpoints");
            if (endpoints == null) {
                continue;
            }

            for (int j = 0; j < endpoints.length(); j++) {
                JSONObject endpoint = endpoints.optJSONObject(j);
                if (endpoint != null && "public".equals(endpoint.optString("interface"))) {
                    String url = endpoint.optString("url", "");
                    if (!url.isBlank()) {
                        return url;
                    }
                }
            }
        }

        throw new IllegalStateException("No 'public' endpoint found for 'object-store'");
    }

    private static class TokenAccess implements Access {

        private String token;
        private String storageURL;

        @Override
        public void setPreferredRegion(String string) {
            //ignore
        }

        @Override
        public String getToken() {
            return token;
        }

        @Override
        public String getInternalURL() {
            return null;
        }

        @Override
        public String getPublicURL() {
            return storageURL;
        }

        @Override
        public boolean isTenantSupplied() {
            return true; // via {username}:{tenant}
        }

        @Override
        public String getTempUrlPrefix(TempUrlHashPrefixSource tuhps) {
            return null;
        }

    }
}
