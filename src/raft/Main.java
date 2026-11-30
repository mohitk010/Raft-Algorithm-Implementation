package raft;
import java.util.*;
import java.util.concurrent.CompletableFuture;

public class Main {
    public static void main(String[] args) {
        List<Integer> temp = new ArrayList<>();
        Node node = new Node(0, temp, null);
        node.tempLeader();
        CompletableFuture<Boolean> check =  node.submitPut("x", "1");
        System.out.println("x" + check.join());
       check=  node.submitPut("y", "2");
        System.out.println("x" + check.join());
        check = node.submitPut("x", "3");
        System.out.println("x" + check.join());
        check = node.submitPut("z", "4");
        System.out.println("x" + check.join());
        System.out.println(node.get("x"));
        System.out.println(node.get("y"));
        System.out.println(node.get("z"));
    }
}
