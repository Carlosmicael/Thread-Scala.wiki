# Programacion Concurrente en Scala
![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/75ca41b6-5a0e-489a-b3a3-9f02d8d20895)

La concurrencia en Scala es una característica poderosa que permite a los desarrolladores escribir programas que pueden realizar múltiples tareas simultáneamente, aprovechando al máximo los recursos disponibles y mejorando el rendimiento de las aplicaciones. Scala ofrece varias herramientas y abstracciones para trabajar con concurrencia de manera efectiva, incluidos hilos, futuros, actores y el modelo de programación funcional.

Los Futuros en Scala (implementados en varias librerias) y el modelo de actores en Akka, permiten modelar e implementar soluciones que aprovechan las características del hardware moderno: Múltiples núcleos de procesamiento, centenares de millas de megas de memoria; redundando en la capacidad de soportar concurrencia aumentando su disponibilidad y comportamiento correcto.

## Futuros en Scala
Un Futuro en Scala es un objeto que contendrá un valor que posiblemente aún no existe pero se espera que se obtenga eventualmente. Los Futuros permiten avanzar en el flujo de instrucciones mientras se obtiene el valor esperado en paralelo.

* **Definición**: Para definir un Futuro, se necesita un ExecutionContext, responsable de ejecutar el cálculo del Futuro en un nuevo hilo o en un pool de hilos. Scala proporciona un ExecutionContext por defecto respaldado por una ForkJoinPool.

* **Uso de Futuros**: Los Futuros se utilizan para manejar asincronía. Se pueden componer y manipular usando funciones como map y flatMap. Los Futuros en Scala pueden estar en tres estados: incompleto, completado con éxito o completado con error.


* **Ejemplo:**

```scala
// Importación de las clases necesarias para trabajar con futures y promesas
import scala.concurrent.{Promise, Future, Await}
import scala.concurrent.duration._

object Futures_ConcurrenciaScala_Akka {
  // Definición del método main
  def main(args: Array[String]): Unit = {
    // Definición de la primera función que simula una tarea
    def function1(): Int = {
      println("Starting function 1") // Mensaje indicando el inicio de la tarea 1
      Thread.sleep(1000) // Simulación de una tarea que tarda 1 segundo
      println("Completed function 1") // Mensaje indicando la finalización de la tarea 1
      1 // Retorna un valor
    }

    // Definición de la segunda función que simula otra tarea
    def function2(): Int = {
      println("Starting function 2") // Mensaje indicando el inicio de la tarea 2
      Thread.sleep(1000) // Simulación de una tarea que tarda 1 segundo
      println("Completed function 2") // Mensaje indicando la finalización de la tarea 2
      2 // Retorna un valor
    }

    // Creación de dos promesas para almacenar los resultados de las funciones
    val promise1 = Promise[Int]() // Promesa para la función 1
    val promise2 = Promise[Int]() // Promesa para la función 2

    // Ejecución de la primera función en un future
    val future1: Future[Int] = Future {
      val result = function1() // Llamada a la función 1
      promise1.success(result) // Se completa la promesa con el resultado de la función
      result // Se retorna el resultado
    }

    // Ejecución de la segunda función en un future
    val future2: Future[Int] = Future {
      val result = function2() // Llamada a la función 2
      promise2.success(result) // Se completa la promesa con el resultado de la función
      result // Se retorna el resultado
    }

    // Combinación de los resultados de las promesas en un future combinado
    val combinedFuture = for {
      result1 <- promise1.future // Se espera el resultado de la promesa 1
      result2 <- promise2.future // Se espera el resultado de la promesa 2
    } yield (result1, result2) // Se combinan los resultados en una tupla

    // Se espera a que el future combinado se complete y se obtienen los resultados
    val results = Await.result(combinedFuture, Duration.Inf)

    // Impresión de los resultados obtenidos
    println(s"Function 1 result: ${results._1}") // Se imprime el resultado de la función 1
    println(s"Function 2 result: ${results._2}") // Se imprime el resultado de la función 2
  }
}

```

## Actores en Scala y Akka
Akka es una librería que implementa el modelo de actores en Scala. Este modelo es ventajoso para mantener el estado y protegerlo de la concurrencia, permitiendo soluciones que combinan el modelo de actores con los principios del diseño orientado a objetos (POO).
* **Modelo de Actores**:Los actores pueden mantener estado y protegerlo, similar a los objetos en POO. Interactúan mediante el intercambio de mensajes, protegiendo su encapsulamiento. Esto permite diseñar soluciones simples y potentes que son fáciles de razonar y mantener.

* **Ejemplo De Concurrencia:**

```scala
// Importación de las clases necesarias de Akka
import akka.actor.typed.{ActorRef, ActorSystem, Behavior}
import akka.actor.typed.scaladsl.Behaviors

// Define el mensaje para ejecutar una tarea
object Messages {
  final case class ExecuteTask(taskId: Int)
}

// Objeto que representa el sistema de actores para ejecutar tareas
object Example_ConcurrenciaScalaTodoAka extends App {
  // Crea el primer sistema de actores
  val system: ActorSystem[ExecuteTask] = ActorSystem(TaskActor(), "taskActorSystem")
  // Crea el segundo sistema de actores
  val system2: ActorSystem[ExecuteTask] = ActorSystem(TaskActor2(), "taskActorSystem")
  
  // Envía tres mensajes ExecuteTask a cada sistema de actores
  (1 to 3).foreach { taskId =>
    system ! ExecuteTask(taskId)
    system2 ! ExecuteTask(taskId)
  }
  
  // Espera 4000 milisegundos (4 segundos)
  Thread.sleep(4000)
  
  // Termina ambos sistemas de actores
  system.terminate()
  system2.terminate()
}

// Define el comportamiento del primer actor para ejecutar tareas
object TaskActor {
  def apply(): Behavior[ExecuteTask] = {
    Behaviors.receive { (context, message) =>
      println(s"Executing task ${message.taskId}") // Imprime el inicio de la tarea
      val sum=20+4+6 // Realiza alguna operación
      println(sum) // Imprime el resultado de la operación
      Thread.sleep(1000) // Simula una tarea que tarda 1 segundo
      println(s"Task ${message.taskId} completed") // Imprime la finalización de la tarea
      Behaviors.same // Retorna el mismo comportamiento
    }
  }
}

// Define el comportamiento del segundo actor para ejecutar tareas
object TaskActor2 {
  def apply(): Behavior[ExecuteTask] = {
    Behaviors.receive { (context, message) =>
      println(s"Executing task_Hilo2 ${message.taskId}") // Imprime el inicio de la tarea
      val sum = 5+5+5 // Realiza alguna operación
      println(sum) // Imprime el resultado de la operación
      Thread.sleep(1000) // Simula una tarea que tarda 1 segundo
      println(s"Task_Hilo2 ${message.taskId} completed") // Imprime la finalización de la tarea
      Behaviors.same // Retorna el mismo comportamiento
    }
  }
}

```


## Colecciones Paralelas
Las colecciones paralelas en Scala son estructuras de datos que permiten realizar operaciones en paralelo en los elementos de la colección. Estas colecciones aprovechan la concurrencia y los múltiples núcleos de la CPU para mejorar el rendimiento al procesar grandes conjuntos de datos.
Las colecciones paralelas funcionan dividiendo el trabajo en varios subconjuntos y ejecutando estas operaciones en paralelo en diferentes hilos o núcleos de CPU. Posteriormente, los resultados parciales se combinan eficientemente para obtener el resultado final Algunas colecciones paralelas en Scala incluyen => ParSeq,ParVector,ParArray, entre otras.  

* **Ejemplo De Coleccion Paralela:**

```scala
import scala.concurrent.duration._ // Importa las clases de duración de Scala para manejar el tiempo

object ParallelVsSequentialExample {
  def main(args: Array[String]): Unit = {
    val list = (1 to 1000000).toList // Crea una lista de números del 1 al 1,000,000

    def complexOperation(n: Int): Int = { // Define una función que realiza una operación compleja en un número entero
      var result = 0.0
      for (i <- 1 to 1000) {
        result += Math.sqrt(n + i)
      }
      result.toInt
    }

    def measureTime[T](block: => T): Long = { // Define una función para medir el tiempo de ejecución de una operación
      val startTime = System.nanoTime() // Registra el tiempo de inicio de la operación
      block // Ejecuta la operación
      val endTime = System.nanoTime() // Registra el tiempo de finalización de la operación
      (endTime - startTime).nanos.toMillis // Calcula la duración de la operación en milisegundos
    }

    val durationSeq = (1 to 5).map { _ => // Realiza 5 iteraciones
      measureTime { // Mide el tiempo de ejecución de la siguiente operación
        val filteredSeq = list.filter(_ % 2 == 0).map(complexOperation) // Filtra y mapea la lista secuencialmente
      }
    }.sum / 5 // Calcula el tiempo promedio de ejecución de las 5 iteraciones

    val parallelList = list.par // Convierte la lista en una colección paralela

    val durationPar = (1 to 5).map { _ => // Realiza 5 iteraciones
      measureTime { // Mide el tiempo de ejecución de la siguiente operación
        val filteredPar = parallelList.filter(_ % 2 == 0).map(complexOperation) // Filtra y mapea la lista de forma paralela
      }
    }.sum / 5 // Calcula el tiempo promedio de ejecución de las 5 iteraciones

    println(s"Tiempo de ejecución secuencial: $durationSeq ms") // Imprime el tiempo promedio de ejecución secuencial
    println(s"Tiempo de ejecución paralelo: $durationPar ms") // Imprime el tiempo promedio de ejecución paralelo
  }
}

```




![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/8c7454d8-4402-46e4-aa5e-92fc85ce0428)

# Diferencias y Similitudes entre Java y Scala
![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/3999ca63-4ee4-4bfd-8d15-7931f9017f03)



![Captura de pantalla 2024-05-21 082040](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/e1acfb9d-e445-4302-9a0b-221691abd74d)

# Solucion a problemas comunes en la programación concurrente

![image](https://github.com/Carlosmicael/Thread-Scala/assets/116389799/e3dd5db3-228b-4db7-9834-8b3eec7a3105)

## 1. Data Race Condition
Una condición de carrera ocurre cuando dos o más threads acceden a datos compartidos y tratan de cambiarlos simultáneamente, lo que puede producir resultados indeterminados.
### Solución
* Promover el uso de estructuras de datos inmutables que no pueden cambiar una vez creadas, eliminando así las condiciones de carrera.
* Usando modelo de actores (Akka), cada actor posee su propio estado y sólo puede ser modificado a través de mensajes, asegurando que no hay acceso concurrente no controlado.
* Usando ZIO STM, las operaciones sobre la memoria compartida son atómicas y transaccionales, asegurando que múltiples threads no puedan causar condiciones de carrera.

* **Ejemplo utilizando concurrencia en Akka:**

```scala
import akka.actor.{Actor, ActorSystem, Props} // Importa las clases necesarias de Akka
import akka.pattern.ask // Importa la función de ask para enviar mensajes a los actores y recibir respuestas
import akka.util.Timeout // Importa la clase Timeout para establecer un tiempo de espera
import scala.concurrent.duration._ // Importa las clases de duración de Scala para manejar el tiempo

// Define un actor que maneja el estado del contador y procesa los mensajes para modificarlo
class CounterActor extends Actor {
  var counter: Int = 1 // Inicializa el contador en 1

  // Implementa el comportamiento del actor
  def receive: Receive = {
    case CounterActor.Increment => // Mensaje para incrementar el contador
      counter += 1 // Incrementa el contador en 1
    case CounterActor.Decrement => // Mensaje para decrementar el contador
      counter -= 1 // Decrementa el contador en 1
    case CounterActor.GetValue => // Mensaje para obtener el valor actual del contador
      sender() ! counter // Envía el valor actual del contador de vuelta al remitente
  }
}

// Define los mensajes como objetos en el ámbito del objeto CounterActor
object CounterActor {
  case object Increment // Mensaje para incrementar el contador
  case object Decrement // Mensaje para decrementar el contador
  case object GetValue // Mensaje para obtener el valor actual del contador
}

// Define el objeto principal que ejecuta el ejemplo de uso del actor
object AkkaActorExample extends App {
  val system = ActorSystem("CounterSystem") // Crea el sistema de actores
  private val counterActor = system.actorOf(Props[CounterActor], "counterActor") // Crea una instancia del actor CounterActor
  counterActor ! CounterActor.Increment // Envía un mensaje para incrementar el contador
  counterActor ! CounterActor.Increment // Envía un mensaje para incrementar el contador
  counterActor ! CounterActor.Decrement // Envía un mensaje para decrementar el contador
  counterActor ! CounterActor.GetValue // Envía un mensaje para obtener el valor actual del contador
  implicit val timeout: Timeout = Timeout(5.seconds) // Establece un tiempo de espera para las operaciones asincrónicas
  import system.dispatcher // Importa el ejecutor del sistema de actores para gestionar operaciones asincrónicas
  val result = counterActor ? CounterActor.GetValue // Envía una pregunta para obtener el valor actual del contador
  result.onComplete { value => // Maneja la respuesta recibida asincrónicamente
    println(s"Valor final del contador: ${value.get}") // Imprime el valor final del contador obtenido en la respuesta
    system.terminate() // Termina el sistema de actores después de obtener el resultado
  }
}

```




## 2. Deadlock
Un deadlock ocurre cuando dos o más threads se bloquean mutuamente esperando recursos que los otros tienen, resultando en un ciclo de espera.
### Solución
* Evitar bloqueos explícitos. Los actores manejan mensajes de manera asincrónica, eliminando la posibilidad de deadlock por diseño.
* Las transacciones en ZIO STM son abortables y reintentables, lo que puede prevenir los deadlocks al no mantener bloqueos permanentes.

* **Ejemplo Utilizando Akka:**

```scala
import akka.actor._ // Importa las clases necesarias de Akka

// Define el actor ActorA que maneja el recurso A
class ActorA extends Actor {
  var resourceA: Int = 0 // Inicializa el recurso A en 0

  // Define el comportamiento del actor
  def receive: Receive = {
    case IncrementA => // Mensaje para incrementar el recurso A
      resourceA += 1 // Incrementa el recurso A en 1
      println(s"ActorA: Incrementando recurso A a $resourceA") // Imprime el mensaje de incremento del recurso A
      sender() ! Ack // Envía una confirmación al remitente
    case GetResourceA => // Mensaje para obtener el valor del recurso A
      sender() ! ResourceAValue(resourceA) // Envía el valor del recurso A al remitente
  }
}

// Define el actor ActorB que maneja el recurso B
class ActorB extends Actor {
  var resourceB: Int = 0 // Inicializa el recurso B en 0

  // Define el comportamiento del actor
  def receive: Receive = {
    case IncrementB => // Mensaje para incrementar el recurso B
      resourceB += 1 // Incrementa el recurso B en 1
      println(s"ActorB: Incrementando recurso B a $resourceB") // Imprime el mensaje de incremento del recurso B
      sender() ! Ack // Envía una confirmación al remitente
    case GetResourceB => // Mensaje para obtener el valor del recurso B
      sender() ! ResourceBValue(resourceB) // Envía el valor del recurso B al remitente
  }
}

// Define los mensajes utilizados por los actores
case object IncrementA // Mensaje para incrementar el recurso A
case object IncrementB // Mensaje para incrementar el recurso B
case object GetResourceA // Mensaje para obtener el valor del recurso A
case object GetResourceB // Mensaje para obtener el valor del recurso B
case object Ack // Confirmación de recepción del mensaje
case class ResourceAValue(value: Int) // Valor del recurso A
case class ResourceBValue(value: Int) // Valor del recurso B

// Define el objeto principal que ejecuta el ejemplo de deadlock
object AkkaDeadlockExample extends App {
  val system = ActorSystem("DeadlockSystem") // Crea el sistema de actores

  // Crea las instancias de los actores ActorA y ActorB
  private val actorA = system.actorOf(Props[ActorA], "actorA")
  private val actorB = system.actorOf(Props[ActorB], "actorB")

  // Envía mensajes para incrementar los recursos A y B
  actorA ! IncrementA
  actorB ! IncrementB

  // Envía mensajes para obtener los valores de los recursos A y B
  actorA ! GetResourceA
  actorB ! GetResourceB

  // Termina el sistema de actores
  system.terminate()
}

```



## 3. Livelock
Un livelock es similar a un deadlock, pero los estados de los threads cambian continuamente con respecto a uno otro, sin hacer ningún progreso.
### Solución
* Diseñar protocolos de mensajes que aseguren el progreso y evitar respuestas repetitivas entre actores.
* Asegurar que las transacciones en STM tienen condiciones de progreso y reintentos eficientes.
## 4. Resource Starvation
La inanición de recursos ocurre cuando un thread no puede acceder a los recursos necesarios para ejecutar porque otros threads monopolizan estos recursos.
### Solución
* Usando Akka, los actores pueden ser configurados con estrategias de planificación que aseguren una asignación justa de recursos.
* Utilizar colas de trabajo (como Queue en ZIO) para distribuir las tareas de manera justa entre los trabajadores.

* **Ejemplo Utilizando Akka para la concurrencia:**

```scala
import akka.actor._ // Importa las clases necesarias de Akka

// Define el actor Resource que representa el recurso compartido
class Resource extends Actor {
  def receive: Receive = {
    case Request => // Mensaje para solicitar el recurso
      println(s"Resource: Recibida solicitud de ${sender()}") // Imprime un mensaje indicando la solicitud y quién la envió
      Thread.sleep(100) // Simula un proceso de solicitud que tarda 100 milisegundos
      sender() ! Done // Envía un mensaje de confirmación al remitente

    case Release => // Mensaje para liberar el recurso
      println("Resource: Recurso liberado y disponible nuevamente") // Imprime un mensaje indicando que el recurso ha sido liberado
  }
}

// Define el actor Worker que representa el trabajador que solicita y libera el recurso
class Worker(resource: ActorRef) extends Actor {
  def receive: Receive = {
    case Request => // Mensaje para solicitar el recurso
      println(s"Worker: Solicitando recurso a ${resource}") // Imprime un mensaje indicando que el trabajador está solicitando el recurso
      resource ! Request // Envía un mensaje de solicitud al recurso

    case Done => // Mensaje de confirmación de que la tarea se ha completado
      println("Worker: Proceso completado, liberando recurso") // Imprime un mensaje indicando que la tarea ha sido completada
      resource ! Release // Envía un mensaje para liberar el recurso
  }
}

// Define los mensajes utilizados por los actores
case object Request // Mensaje para solicitar el recurso
case object Release // Mensaje para liberar el recurso
case object Done // Mensaje de confirmación de tarea completada

// Define el objeto principal que ejecuta el ejemplo de solución a Resource Starvation
object ResourceStarvationSolution extends App {
  val system = ActorSystem("ResourceStarvationSystem") // Crea el sistema de actores

  // Crea las instancias de los actores Resource y tres instancias de Worker que comparten el mismo recurso
  private val resource = system.actorOf(Props[Resource], "resource")
  private val worker1 = system.actorOf(Props(new Worker(resource)), "worker1")
  private val worker2 = system.actorOf(Props(new Worker(resource)), "worker2")
  private val worker3 = system.actorOf(Props(new Worker(resource)), "worker3")

  // Envía mensajes de solicitud de recurso a los trabajadores
  worker1 ! Request
  worker2 ! Request
  worker3 ! Request
}

```




## 5. Priority Inversion
La inversión de prioridad ocurre cuando un thread de baja prioridad posee un recurso necesario para un thread de alta prioridad, y los threads intermedios impiden al de baja prioridad liberar el recurso.
### Solución
* El modelo de actores de Akka evita directamente la inversión de prioridad al manejar la concurrencia sin bloqueos tradicionales.
*** Proporciona mecanismos que pueden priorizar transacciones, aunque este es un aspecto más avanzado y específico del sistema STM utilizado.**

* **Ejemplo Utilizando Akka:**

```scala
import akka.actor._ // Importa las clases necesarias de Akka

// Define los mensajes utilizados por los actores para representar diferentes prioridades
case object HighPriorityMessage // Mensaje de alta prioridad
case object MediumPriorityMessage // Mensaje de media prioridad
case object LowPriorityMessage // Mensaje de baja prioridad

// Define el actor que maneja los mensajes de baja prioridad
class LowPriorityActor extends Actor {
  def receive: Receive = {
    case LowPriorityMessage => // Maneja el mensaje de baja prioridad
      println("LowPriorityActor: Procesando mensaje de baja prioridad") // Imprime un mensaje indicando que está procesando el mensaje
      sender() ! Done // Envía un mensaje de confirmación al remitente
  }
}

// Define el actor que maneja los mensajes de media prioridad
class MediumPriorityActor extends Actor {
  def receive: Receive = {
    case MediumPriorityMessage => // Maneja el mensaje de media prioridad
      println("MediumPriorityActor: Procesando mensaje de media prioridad") // Imprime un mensaje indicando que está procesando el mensaje
      sender() ! Done // Envía un mensaje de confirmación al remitente
  }
}

// Define el actor que maneja los mensajes de alta prioridad
class HighPriorityActor(mediumPriorityActor: ActorRef) extends Actor {
  def receive: Receive = {
    case HighPriorityMessage => // Maneja el mensaje de alta prioridad
      println("HighPriorityActor: Procesando mensaje de alta prioridad") // Imprime un mensaje indicando que está procesando el mensaje
      mediumPriorityActor ! MediumPriorityMessage // Envía un mensaje de media prioridad al actor de media prioridad
      sender() ! Done // Envía un mensaje de confirmación al remitente
  }
}

// Define el objeto principal que ejecuta el ejemplo de solución a Priority Inversion
object PriorityInversionSolution extends App {
  val system = ActorSystem("PriorityInversionSystem") // Crea el sistema de actores

  // Crea instancias de los actores de baja, media y alta prioridad
  private val lowPriorityActor = system.actorOf(Props[LowPriorityActor], "lowPriorityActor")
  private val mediumPriorityActor = system.actorOf(Props[MediumPriorityActor], "mediumPriorityActor")
  private val highPriorityActor = system.actorOf(Props(new HighPriorityActor(mediumPriorityActor)), "highPriorityActor")

  // Envía un mensaje de alta prioridad al actor de alta prioridad
  highPriorityActor ! HighPriorityMessage
  // Envía un mensaje de baja prioridad al actor de baja prioridad
  lowPriorityActor ! LowPriorityMessage
}
```