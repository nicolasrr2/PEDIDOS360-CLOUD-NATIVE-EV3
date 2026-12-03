package cl.duoc.dsy1107.pedidos360.kafkaadmin.controller;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import cl.duoc.dsy1107.pedidos360.kafkaadmin.exception.AdminExceptions.ConflictException;
import cl.duoc.dsy1107.pedidos360.kafkaadmin.service.KafkaAdminService;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@WebMvcTest(KafkaAdminController.class)
class KafkaAdminControllerTest {
    @Autowired
    private MockMvc mvc;

    @MockBean
    private KafkaAdminService service;

    @Test
    void clusterReturnsBrokerCount() throws Exception {
        when(service.cluster()).thenReturn(Map.of("clusterId", "test",
                "controller", 1, "brokers", List.of(Map.of("id", 1))));
        mvc.perform(get("/admin/cluster"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.clusterId").value("test"));
    }

    @Test
    void rejectsInvalidTopicName() throws Exception {
        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"bad name\",\"partitions\":3,\"replicationFactor\":3,\"config\":{}}"))
                .andExpect(status().isBadRequest());
        Mockito.verifyNoInteractions(service);
    }

    @Test
    void rejectsTopicCreationWithMissingRequiredValues() throws Exception {
        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"valid-topic\",\"config\":{}}"))
                .andExpect(status().isBadRequest());
        Mockito.verifyNoInteractions(service);
    }

    @Test
    void rejectsNullRequestBodies() throws Exception {
        mvc.perform(post("/admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("null"))
                .andExpect(status().isBadRequest());
        mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                        .put("/admin/groups/ev3-admin-test-group-validation/offsets")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("null"))
                .andExpect(status().isBadRequest());
        Mockito.verifyNoInteractions(service);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"offsets\":null}",
            "{\"offsets\":{}}",
            "{\"offsets\":{\"topic\":null}}",
            "{\"offsets\":{\"topic\":{}}}",
            "{\"offsets\":{\"\":{ \"0\":0}}}",
            "{\"offsets\":{\"topic\":{\"-1\":0}}}",
            "{\"offsets\":{\"topic\":{\"0\":-1}}}",
            "{\"offsets\":{\"topic\":{\"0\":null}}}"
    })
    void rejectsInvalidOffsetRequests(String request) throws Exception {
        mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                        .put("/admin/groups/ev3-admin-test-group-validation/offsets")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(request))
                .andExpect(status().isBadRequest());
        Mockito.verifyNoInteractions(service);
    }

    @Test
    void protectedTopicDeleteReturnsConflictWithoutCallingKafkaAdmin() throws Exception {
        Mockito.doThrow(new ConflictException("Topic protegido"))
                .when(service).deleteTopic("pedidos360.solicitudes.events");

        mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
                        .delete("/admin/topics/pedidos360.solicitudes.events"))
                .andExpect(status().isConflict());
        Mockito.verify(service).deleteTopic("pedidos360.solicitudes.events");
    }
}
