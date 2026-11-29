package cl.duoc.dsy1107.pedidos360.kafkaadmin.controller;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import cl.duoc.dsy1107.pedidos360.kafkaadmin.dto.TopicCreateRequest;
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
}
