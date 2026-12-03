/*
 * étudiants : GOUTAL Thomas, DESHORMEAUX Vivian
 */

#if defined HAVE_CONFIG_H
#include "config.h"
#endif

#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/ipc.h>
#include <sys/sem.h>

#include "utils.h"
#include "myassert.h"

#include "client_master.h"
#include "master_worker.h"

/************************************************************************
 * Données persistantes d'un master
 ************************************************************************/
typedef struct
{
    // communication avec le client
    int semClients; //mutex entre clients (init 1), un seul client à la fois parle au master
    int semSync; //init 0, le master attend que le client ait fini avant de rouvrir les tubes pour le client suivant, en résumé c'est un peu comme un feu vert
    int fdFromClient; //tube nommé client -> master (lecture) (numéro 1 sur le schéma 3.1)
    int fdToClient; //tube nommé master -> client (écriture) (numéro 2 sur le schéma 3.1)

    // données internes
    pid_t firstWorkerPid; // pid de la racine, -1 si ensemble vide

    // communication avec le premier worker (double tubes)
    int fdToFirstWorker; //master -> 1er worker, écriture : ordres envoyés à la racine
    int fdFromFirstWorker; //1er worker -> master, lecture : résultats remontés par la racine (sum, howmany, print)
    
    // communication en provenance de tous les workers (un seul tube en lecture)
    int fdFromWorkers; //tube commun workers -> master, lecture : réponse du worker concerné (exist, insert, min, max)
} Data;


/************************************************************************
 * Usage et analyse des arguments passés en ligne de commande
 ************************************************************************/
static void usage(const char *exeName, const char *message)
{
    fprintf(stderr, "usage : %s\n", exeName);
    if (message != NULL)
        fprintf(stderr, "message : %s\n", message);
    exit(EXIT_FAILURE);
}


/************************************************************************
 * initialisation complète
 ************************************************************************/
void init(Data *data)
{
    myassert(data != NULL, "il faut l'environnement d'exécution");

    TRACE0("[master] init data\n");

    int ret;
    TRACE0("[master] creation tubes/semaphores\n");
    // sémaphore 1 : mutex entre clients (initialisé à 1)
    key_t key = ftok(CM_KEY_FILE, ID_MUTCLIENTS); //fabriquer une clé
    myassert(key != -1, "ftok");
    data->semClients = semget(key, 1, IPC_CREAT | IPC_EXCL | CM_SEM_RIGHTS); //création du sémaphore
    myassert(data->semClients != -1, "semget clients");
    ret = semctl(data->semClients, 0, SETVAL, 1); //lui donner sa valeur de départ
    myassert(ret != -1, "semctl clients");

    // sémaphore 2 : synchro fin de client (initialisé à 0)
    key = ftok(CM_KEY_FILE, ID_SEMSYNC);
    myassert(key != -1, "ftok");
    data->semSync = semget(key, 1, IPC_CREAT | IPC_EXCL | CM_SEM_RIGHTS);
    myassert(data->semSync != -1, "semget sync");
    ret = semctl(data->semSync, 0, SETVAL, 0); 
    myassert(ret != -1, "semctl sync");

    // tubes nommés : ouverts/fermés à chaque itération de loop()
    data->fdFromClient = -1;
    data->fdToClient = -1;

    //premier worker
    data->firstWorkerPid = -1;

    // tubes anonymes : créés avec le premier worker (première insertion)
    data->fdToFirstWorker = -1;
    data->fdFromFirstWorker = -1;
    data->fdFromWorkers = -1;
}

void createClientPipes(){
    int ret;

    //creation tubes nommés
    ret = mkfifo(CM_PIPE_C2M, 0600);
    myassert(ret != -1, "mkfifo c2m");
    ret = mkfifo(CM_PIPE_M2C, 0600);
    myassert(ret != -1, "mkfifo m2c");
}

void createFirstWorker(Data *data, float val){
    int ret;
    int toFW[2]; //envoi premier worker
    int fromFW[2]; //reception premier worker
    int fromW[2]; //reception workers

    //creation des tubes
    ret = pipe(toFW);
    myassert(ret != -1, "creation tube toWorker");
    ret = pipe(fromFW);
    myassert(ret != -1, "creation tube fromWorker");
    ret = pipe(fromW);
    myassert(ret != -1, "creation tube fromWorkers");

    data->firstWorkerPid = fork(); //duplication du master
    myassert(data->firstWorkerPid != -1, "duplication master");

    if (data->firstWorkerPid == 0){ //on intercepte immediatement le fils
        //fermeture des extremités inutiles
        ret = close(toFW[1]);
        myassert(ret != -1, "close toFW[1]");
        ret = close(fromFW[0]);
        myassert(ret != -1, "close fromFW[0]");
        ret = close(fromW[0]);
        myassert(ret != -1, "close fromW[0]");

        //transformation int -> str pour passer a exec
        char strToFW[16]; //16 octets = taille d'un int en memoire
        char strFromFW[16];
        char strFromW[16];
        char strVal[32]; //32 octets = taille d'un float en memoire

        snprintf(strToFW, sizeof(strToFW), "%d", toFW[0]);
        snprintf(strFromFW, sizeof(strFromFW), "%d", fromFW[1]); 
        snprintf(strFromW, sizeof(strFromW), "%d", fromW[1]); 
        snprintf(strVal, sizeof(strVal), "%a", val); //%f ne garde que 6 chiffres apres la virgule, ici je le transforme en flottant hexadecimal pour
                                                     //garder tous les chiffres apres la virgule au cas ou on envoie un très gros float

        //transformation en worker
        ret = execl("./worker", "./worker", strVal, strToFW, strFromFW, strFromW, NULL);
        myassert(ret != -1, "exec master");
    }
    else{ //partie master
        //fermeture extremités inutiles
        ret = close(toFW[0]);
        myassert(ret != -1, "close toFW[0]");
        ret = close(fromFW[1]);
        myassert(ret != -1, "close fromFW[1]");
        ret = close(fromW[1]);
        myassert(ret != -1, "close fromW[1]");

        //stockages des extremités utiles
        data->fdToFirstWorker = toFW[1];
        data->fdFromFirstWorker = fromFW[0];
        data->fdFromWorkers = fromW[0];
    }
}

/************************************************************************
 * fin du master
 ************************************************************************/
void orderStop(Data *data)
{
    TRACE0("[master] ordre stop\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;

    if (data->firstWorkerPid != -1) //il y a des workers donc on arrête la racine
    {
        int order = MW_ORDER_STOP;
        ret = write(data->fdToFirstWorker, &order, sizeof(int));
        myassert(ret == sizeof(int), "write ordre stop");
        ret = wait(NULL); //waitpid bloque le master jusqu'à ce que le processus dont on donne le numéro (ici le premier worker) soit terminé
        myassert(ret != -1, "waitpid premier worker");
    }

    orderRet = CM_ANSWER_STOP_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser stop");
}



/************************************************************************
 * quel est la cardinalité de l'ensemble
 ************************************************************************/
void orderHowMany(Data *data)
{
    TRACE0("[master] ordre how many\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    int distinctElems = 0, elems = 0; //si ensemble vide : 0 et 0

    if (data->firstWorkerPid != -1)
    {
        int order = MW_ORDER_HOW_MANY, answer;
        ret = write(data->fdToFirstWorker, &order, sizeof(int));
        myassert(ret == sizeof(int), "write ordre how many");
        //réponse du premier worker : accusé, nb total, nb distincts
        ret = read(data->fdFromFirstWorker, &answer, sizeof(int));
        myassert(ret == sizeof(int), "read accusé how many");
        ret = read(data->fdFromFirstWorker, &elems, sizeof(int));
        myassert(ret == sizeof(int), "read nb elems");
        ret = read(data->fdFromFirstWorker, &distinctElems, sizeof(int));
        myassert(ret == sizeof(int), "read nb distincts");
    }

    orderRet = CM_ANSWER_HOW_MANY_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser how many");
    ret = write(data->fdToClient, &distinctElems, sizeof(int));
    myassert(ret == sizeof(int), "write dist elems");
    ret = write(data->fdToClient, &elems, sizeof(int));
    myassert(ret == sizeof(int), "write total elems");
}


/************************************************************************
 * quel est la minimum de l'ensemble
 ************************************************************************/
void orderMinimum(Data *data)
{
    TRACE0("[master] ordre minimum\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    float min;

    if (data->firstWorkerPid == -1)   // ensemble vide
    {
        orderRet = CM_ANSWER_MINIMUM_EMPTY;
        ret = write(data->fdToClient, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write anwser min empty");
        return;
    }

    int order = MW_ORDER_MINIMUM, answer;
    ret = write(data->fdToFirstWorker, &order, sizeof(int));
    myassert(ret == sizeof(int), "write ordre min");
    // réponse du worker concerné, sur le tube commun : accusé, valeur
    ret = read(data->fdFromWorkers, &answer, sizeof(int));
    myassert(ret == sizeof(int), "read accusé min");
    ret = read(data->fdFromWorkers, &min, sizeof(float));
    myassert(ret == sizeof(float), "read min");

    orderRet = CM_ANSWER_MINIMUM_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser min");
    ret = write(data->fdToClient, &min, sizeof(float));
    myassert(ret == sizeof(float), "write min elems");
}


/************************************************************************
 * quel est la maximum de l'ensemble
 ************************************************************************/
void orderMaximum(Data *data)
{
    TRACE0("[master] ordre maximum\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    float max;

    if (data->firstWorkerPid == -1) //ensemble vide
    {
        orderRet = CM_ANSWER_MAXIMUM_EMPTY;
        ret = write(data->fdToClient, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write anwser max empty");
        return;
    }

    int order = MW_ORDER_MAXIMUM, answer;
    ret = write(data->fdToFirstWorker, &order, sizeof(int));
    myassert(ret == sizeof(int), "write ordre max");
    //réponse du worker concerné, sur le tube commun : accusé, valeur
    ret = read(data->fdFromWorkers, &answer, sizeof(int));
    myassert(ret == sizeof(int), "read accusé max");
    ret = read(data->fdFromWorkers, &max, sizeof(float));
    myassert(ret == sizeof(float), "read max");

    orderRet = CM_ANSWER_MAXIMUM_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser max");
    ret = write(data->fdToClient, &max, sizeof(float));
    myassert(ret == sizeof(float), "write max elem");
}


/************************************************************************
 * test d'existence
 ************************************************************************/
void orderExist(Data *data)
{
    TRACE0("[master] ordre existence\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    float elem;
    int occ;

    //recevoir l'élément à tester en provenance du client
    ret = read(data->fdFromClient, &elem, sizeof(float));
    myassert(ret == sizeof(float), "read elems exists client");

    if (data->firstWorkerPid == -1) //ensemble vide donc forcément absent
    {
        orderRet = CM_ANSWER_EXIST_NO;
        ret = write(data->fdToClient, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write anwser exist no");
        return;
    }

    int order = MW_ORDER_EXIST, answer;
    ret = write(data->fdToFirstWorker, &order, sizeof(int));
    myassert(ret == sizeof(int), "write ordre exist");
    ret = write(data->fdToFirstWorker, &elem, sizeof(float));
    myassert(ret == sizeof(float), "write elem exist");
    //réponse du worker concerné sur le tube commun
    ret = read(data->fdFromWorkers, &answer, sizeof(int));
    myassert(ret == sizeof(int), "read accusé exist");

    if (answer == MW_ANSWER_EXIST_NO)
    {
        orderRet = CM_ANSWER_EXIST_NO;
        ret = write(data->fdToClient, &orderRet, sizeof(int));
        myassert(ret == sizeof(int), "write anwser exist no");
        return;
    }

    ret = read(data->fdFromWorkers, &occ, sizeof(int)); // présent donc la cardinalité suit
    myassert(ret == sizeof(int), "read occ");

    orderRet = CM_ANSWER_EXIST_YES;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser exist");
    ret = write(data->fdToClient, &occ, sizeof(int));
    myassert(ret == sizeof(int), "write occ exists");
}

/************************************************************************
 * somme
 ************************************************************************/
void orderSum(Data *data)
{
    TRACE0("[master] ordre somme\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    float total = 0; //si ensemble vide : 0

    if (data->firstWorkerPid != -1)
    {
        int order = MW_ORDER_SUM, answer;
        ret = write(data->fdToFirstWorker, &order, sizeof(int));
        myassert(ret == sizeof(int), "write ordre sum");
        //réponse du premier worker : accusé, somme
        ret = read(data->fdFromFirstWorker, &answer, sizeof(int));
        myassert(ret == sizeof(int), "read accusé sum");
        ret = read(data->fdFromFirstWorker, &total, sizeof(float));
        myassert(ret == sizeof(float), "read sum");
    }

    orderRet = CM_ANSWER_SUM_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser sum");
    ret = write(data->fdToClient, &total, sizeof(float));
    myassert(ret == sizeof(float), "write sum elems");
}

/************************************************************************
 * insertion d'un élément
 ************************************************************************/
void orderInsert(Data *data)
{
    TRACE0("[master] ordre insertion\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    float elem;

    //recevoir l'élément à insérer en provenance du client
    ret = read(data->fdFromClient, &elem, sizeof(float));
    myassert(ret == sizeof(float), "read insert elem client");

    if (data->firstWorkerPid == -1) //ensemble vide donc on crée la racine
        createFirstWorker(data, elem);
    else
    {
        int order = MW_ORDER_INSERT;
        ret = write(data->fdToFirstWorker, &order, sizeof(int));
        myassert(ret == sizeof(int), "write ordre insert");
        ret = write(data->fdToFirstWorker, &elem, sizeof(float));
        myassert(ret == sizeof(float), "write elem insert");
    }

    //dans les deux cas un worker envoie l'accusé sur le tube commun
    int answer;
    ret = read(data->fdFromWorkers, &answer, sizeof(int));
    myassert(ret == sizeof(int), "read accusé insert");

    orderRet = CM_ANSWER_INSERT_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser insert");
}


/************************************************************************
 * insertion d'un tableau d'éléments
 ************************************************************************/
void orderInsertMany(Data *data)
{
    TRACE0("[master] ordre insertion tableau\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;
    int nb_elem;
    float *elems;

    // recevoir le tableau d'éléments à insérer en provenance du client
    ret = read(data->fdFromClient, &nb_elem, sizeof(int));
    myassert(ret == sizeof(int), "read nb elems insert many");
    elems = malloc(nb_elem*sizeof(float));
    myassert(elems != NULL, "alloc elem tab");

    for(int i=0; i<nb_elem; i++){
        ret = read(data->fdFromClient, &elems[i], sizeof(float));
        myassert(ret == sizeof(float), "read elem insert many");
    }

    //insérer chaque élément comme dans orderInsert
    for(int i=0; i<nb_elem; i++){
        if (data->firstWorkerPid == -1)
            createFirstWorker(data, elems[i]);
        else
        {
            int order = MW_ORDER_INSERT;
            ret = write(data->fdToFirstWorker, &order, sizeof(int));
            myassert(ret == sizeof(int), "write ordre insert many");
            ret = write(data->fdToFirstWorker, &elems[i], sizeof(float));
            myassert(ret == sizeof(float), "write elem insert many");
        }
        int answer;
        ret = read(data->fdFromWorkers, &answer, sizeof(int));
        myassert(ret == sizeof(int), "read accusé insert many");
    }

    orderRet = CM_ANSWER_INSERT_MANY_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser insert many");

    free(elems);
}


/************************************************************************
 * affichage ordonné
 ************************************************************************/
void orderPrint(Data *data)
{
    TRACE0("[master] ordre affichage\n");
    myassert(data != NULL, "il faut l'environnement d'exécution");

    int ret, orderRet;

    if (data->firstWorkerPid != -1)
    {
        int order = MW_ORDER_PRINT, answer;
        ret = write(data->fdToFirstWorker, &order, sizeof(int));
        myassert(ret == sizeof(int), "write ordre print");
        //les workers affichent eux-mêmes, on attend l'accusé du premier worker
        ret = read(data->fdFromFirstWorker, &answer, sizeof(int));
        myassert(ret == sizeof(int), "read accusé print");
    }
    else{
        printf("Tree is empty\n");
    }

    orderRet = CM_ANSWER_PRINT_OK;
    ret = write(data->fdToClient, &orderRet, sizeof(int));
    myassert(ret == sizeof(int), "write anwser print");
}

/************************************************************************
 * boucle principale de communication avec le client
 ************************************************************************/
void loop(Data *data)
{
    bool end = false;
    int ret;

    while (! end)
    {
        //TODO ouverture des tubes avec le client (cf. explications dans client.c)
        TRACE0("[master] attente client\n");
        data->fdToClient = open(CM_PIPE_M2C, O_WRONLY);
        myassert(data->fdToClient != -1, "open M2C pipe");
        data->fdFromClient = open(CM_PIPE_C2M, O_RDONLY);
        myassert(data->fdFromClient != -1, "open C2M pipe");

        int order;
        
        ret = read(data->fdFromClient, &order, sizeof(int));   //TODO pour que ça ne boucle pas, mais recevoir l'ordre du client
        myassert(ret == sizeof(int), "ret getorder");
        switch(order)
        {
          case CM_ORDER_STOP:
            orderStop(data);
            end = true;
            break;
          case CM_ORDER_HOW_MANY:
            orderHowMany(data);
            break;
          case CM_ORDER_MINIMUM:
            orderMinimum(data);
            break;
          case CM_ORDER_MAXIMUM:
            orderMaximum(data);
            break;
          case CM_ORDER_EXIST:
            orderExist(data);
            break;
          case CM_ORDER_SUM:
            orderSum(data);
            break;
          case CM_ORDER_INSERT:
            orderInsert(data);
            break;
          case CM_ORDER_INSERT_MANY:
            orderInsertMany(data);
            break;
          case CM_ORDER_PRINT:
            orderPrint(data);
            break;
          default:
            myassert(false, "ordre inconnu");
            exit(EXIT_FAILURE);
            break;
        }

        //TODO fermer les tubes nommés
        ret = close(data->fdToClient);
        myassert(ret != -1, "close M2C pipe");
        ret = close(data->fdFromClient);
        myassert(ret != -1, "close C2M pipe");    
        //     il est important d'ouvrir et fermer les tubes nommés à chaque itération
        //     voyez-vous pourquoi ? 
        //TODO attendre ordre du client avant de continuer (sémaphore pour une précédence)
        struct sembuf semSyncGet = {0, -1, 0};
        ret = semop(data->semSync, &semSyncGet, 1);
        myassert(ret != -1, "get sync sem");

        TRACE0("[master] fin ordre\n\n");
    }
}

void destroyRessources(Data *data)
{
    // Libération des ressources
    TRACE0("[master] destrution ressources\n");
    int ret;
    ret = unlink(CM_PIPE_C2M);
    myassert(ret != -1, "unlink c2m");
    ret = unlink(CM_PIPE_M2C);
    myassert(ret != -1, "unlink m2c");
    ret = semctl(data->semClients, -1, IPC_RMID);
    myassert(ret != -1, "semctl rm clients");
    ret = semctl(data->semSync, -1, IPC_RMID);
    myassert(ret != -1, "semctl rm sync");
}

/************************************************************************
 * Fonction principale
 ************************************************************************/

//TODO N'hésitez pas à faire des fonctions annexes ; si les fonctions main
//TODO et loop pouvaient être "courtes", ce serait bien


int main(int argc, char * argv[])
{
    if (argc != 1)
        usage(argv[0], NULL);

    TRACE0("[master] début\n");

    Data data;

    createClientPipes();
    init(&data);

    loop(&data);

    destroyRessources(&data);

    TRACE0("[master] terminaison\n");
    return EXIT_SUCCESS;
}